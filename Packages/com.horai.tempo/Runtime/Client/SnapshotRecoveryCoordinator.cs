#nullable enable
using System;
using System.Threading.Tasks;
using System.Threading;
using System.Diagnostics;
using System.Collections.Generic;

namespace Horai
{
    // 时间取自调用方的单调时钟，单位为秒。
    public enum SnapshotInstallStatus { Pending, Installed, Rejected, HashMismatch }

    public sealed class SnapshotRecoveryCoordinator
    {
        private readonly int frameWindow, maxSnapshotBytes, maxFailures, commandsPerFrame;
        private readonly double timeout;
        private readonly RecoveryResourceBudget? resources;
        private bool admitted;
        private bool Fifo => resources != null && resources.MaxWaiters > 0;
        // 含已分配数组。元数据到达前按最少一块预留，重排时按已知块数。
        private long reservedPayload;
        private int expectedChunks = 1;
        internal bool Saturated { get; private set; }

        private LinkedListNode<byte>? ticket;
        internal bool Waiting => ticket != null;
        private BufferedSlot[] slots = Array.Empty<BufferedSlot>();
        private OrderedCommand[] commandPool = Array.Empty<OrderedCommand>();
        private readonly int commandCount;
        private long RingBytes => (long)frameWindow * (IntPtr.Size == 8 ? 24 : 16) + 16L * commandCount;

        internal bool TryAdmit()
        {
            if (admitted) return true;
            long payload = Fifo ? (long)maxSnapshotBytes + expectedChunks : 0;
            if (resources != null && !resources.TryEnter(RingBytes, payload, ref ticket)) return false;
            reservedPayload = payload;
            try
            {
                if (slots.Length == 0)
                {
                    var buffer = new BufferedSlot[frameWindow];
                    commandPool = new OrderedCommand[commandCount];
                    slots = buffer;
                }
                return admitted = true;
            }
            catch
            {
                resources?.ReleaseRing(RingBytes, true, reservedPayload);
                reservedPayload = 0;
                throw;
            }
        }

        internal void CancelWait(bool timedOut)
        {
            if (ticket == null) return;
            resources!.Cancel(ticket, timedOut);
            ticket = null;
        }

        private void Leave(bool retainReader = false)
        {
            if (!admitted) return;
            admitted = false;
            if (resources == null) return;
            if (resources.MaxFrameRingBytes != long.MaxValue)
            {
                slots = Array.Empty<BufferedSlot>();
                commandPool = Array.Empty<OrderedCommand>();
            }
            if (Fifo)
            {
                spareSnapshot = null;
                spareReceived = null;
            }
            resources.ReleaseRing(RingBytes, !retainReader, reservedPayload);
            reservedPayload = 0;
        }

        private int bufferedCount;
        // 缓冲仅按连续帧从低向高消费。取出最高帧后，游标本身即到达该水位。
        private uint highestBuffered;
        private double? deadline;
        private int failures;
        private uint transfer, baseStep, cursor, crc;
        private byte[]? snapshot;
        private bool[]? received;
        // 会话内最多保留一份快照和一份分块标记，空闲数组不接收数据。
        private byte[]? spareSnapshot;
        private bool[]? spareReceived;
        private HashSet<uint>? failedTransfers;
        private int chunkSize, remaining;
        internal int RemainingChunks => remaining;
        private bool installed;
        private Task<uint>? verification;

        // 先取名额再派发，满载时等下一帧轮询，禁止排队的任务长期占用快照。
        public const int BackgroundVerificationLimit = 2;
        private static readonly SemaphoreSlim verificationSlots = new SemaphoreSlim(BackgroundVerificationLimit, BackgroundVerificationLimit);
        public static int BackgroundVerifications => BackgroundVerificationLimit - verificationSlots.CurrentCount;
        private Task<uint>? retiredVerification;
        private int retiredBytes;
        public long PendingVerificationBytes => retiredVerification != null && !retiredVerification.IsCompleted ? retiredBytes : 0;
        // 仅统计下载区的有效容量（含每块一个字节的标记），不包含数组头和固定帧环。
        public long CachedBytes => (long)(spareSnapshot?.Length ?? 0) + (spareReceived?.Length ?? 0);
        public long ActiveBytes => (long)(snapshot?.Length ?? 0) + (received?.Length ?? 0);
        internal bool VerificationPending { get; private set; }
        internal double InstallSeconds { get; private set; }
        internal double InlineChecksumSeconds { get; private set; }

        public void Trim()
        {
            long cached = CachedBytes;
            spareSnapshot = null;
            spareReceived = null;
            // FIFO 重试等待元数据时，即使清空数组也保留准入额度。
            if (cached != 0 && !Fifo) resources?.Release(cached);
        }

        internal SnapshotRecoveryCoordinator(int frameWindow, int maxSnapshotBytes, int maxFailures, double timeout,
            int commandsPerFrame, RecoveryResourceBudget? resources)
            : this(frameWindow, maxSnapshotBytes, maxFailures, timeout, commandsPerFrame)
        {
            this.resources = resources;
        }

        public SnapshotRecoveryCoordinator(int frameWindow, int maxSnapshotBytes, int maxFailures, double timeout,
            int commandsPerFrame = 8)
        {
            if (frameWindow < 1 || maxSnapshotBytes < 1 || maxFailures < 1 || commandsPerFrame < 0 ||
                timeout <= 0 || double.IsNaN(timeout) || double.IsInfinity(timeout))
                throw new ArgumentOutOfRangeException(nameof(timeout), "Recovery bounds must be positive and finite.");

            this.frameWindow = frameWindow;
            this.maxSnapshotBytes = maxSnapshotBytes;
            this.maxFailures = maxFailures;
            this.timeout = timeout;
            this.commandsPerFrame = commandsPerFrame;
            commandCount = checked(frameWindow * commandsPerFrame);
        }

        public bool HasBudget(double now)
        {
            if (failures < maxFailures && (!deadline.HasValue || now < deadline.Value))
                return true;
            Trim();
            return false;
        }

        // 校验任务仍在读的数组只交给任务持有，禁止重试或下一组覆盖。
        private void ReleaseTransfer()
        {
            if (snapshot != null)
            {
                spareReceived = received;
                if (verification != null && !verification.IsCompleted)
                {
                    retiredVerification = verification;
                    retiredBytes = snapshot.Length;
                    if (Fifo) reservedPayload -= retiredBytes;
                    resources?.ReleaseAfter(verification, retiredBytes);
                    Leave(retainReader: true);
                    spareSnapshot = null;
                }
                else spareSnapshot = snapshot;
            }
            VerificationPending = false;
            verification = null;
            snapshot = null;
            received = null;
        }

        internal void Retire()
        {
            failures = maxFailures;
            ReleaseTransfer();
            CancelWait(false);
            Leave();
            installed = false;
            ClearBuffered();
        }

        // 仅由拥有此恢复器的会话在上一组退出后调用，跨组不能继承超时或失败的传输 ID。
        internal void RestartGroup()
        {
            expectedChunks = 1;
            deadline = null;
            failures = 0;
            transfer = 0;
            failedTransfers?.Clear();
        }

        // 服务端为这次传输分配 ID，并声明基准帧、字节数、块数和校验值。重试可借用上次的数组，但必须从空分块标记重新接收。
        /// <summary>为一次快照传输建立接收状态。同组重试可以复用数组，但必须重新收齐本次传输的分块。</summary>
        public bool Begin(uint id, uint step, int length, int chunks, uint checksum, double now)
        {
            Saturated = false;
            if (snapshot != null || installed || id == 0 || id == transfer || length < 1 ||
                length > maxSnapshotBytes || chunks < 1 || chunks > length || !HasBudget(now) ||
                (failedTransfers?.Contains(id) ?? false))
                return false;

            int size = 1 + (length - 1) / chunks;
            if (1 + (length - 1) / size != chunks || !TryAdmit())
                return false;

            // 先丢弃不匹配的缓存，匹配部分已经计入共享预算，只申请差额。
            long cached = CachedBytes;
            if (spareSnapshot?.Length != length) spareSnapshot = null;
            if (spareReceived?.Length != chunks) spareReceived = null;
            if (Fifo)
            {
                expectedChunks = chunks;
                long required = (long)length + chunks;
                if (!resources!.TryReserve(required - reservedPayload))
                {
                    // 放弃本次请求，不能持有部分额度等待其他下载者归还。
                    Leave();
                    Saturated = true;
                    return false;
                }
                reservedPayload = required;
            }
            else if (resources != null)
            {
                if (cached != CachedBytes) resources.Release(cached - CachedBytes);
                if (!resources.TryReserve((long)length + chunks - CachedBytes))
                {
                    Saturated = true;
                    return false;
                }
            }
            try
            {
                snapshot = spareSnapshot ?? new byte[length];
                if (spareSnapshot != null) Array.Clear(snapshot, 0, length);
                received = spareReceived ?? new bool[chunks];
                if (spareReceived != null) Array.Clear(received, 0, chunks);
            }
            catch
            {
                snapshot = spareSnapshot = null;
                received = spareReceived = null;
                if (!Fifo) resources?.Release((long)length + chunks);
                Leave();
                throw;
            }
            spareSnapshot = null;
            spareReceived = null;
            // 沿用首次下载的截止时间，避免反复重试让恢复无限延期。
            deadline ??= now + timeout;
            transfer = id;
            baseStep = cursor = step;
            crc = checksum;
            chunkSize = size;
            remaining = chunks;
            ClearBuffered();
            return true;
        }

        /// <summary>放弃本次传输并返回是否还有重试机会。下一次下载需要新的传输标识。</summary>
        public bool FailTransfer(double now)
        {
            if (snapshot == null && !installed)
                return false;
            failures++;
            ReleaseTransfer();
            bool canRetry = HasBudget(now);
            if (canRetry)
                (failedTransfers ??= new HashSet<uint>()).Add(transfer);
            installed = false;
            ClearBuffered();
            return canRetry;
        }

        // 先核对传输 ID 和分块边界。上次下载的迟到分块不能覆盖本次缓冲，也不能算作已收到的新块。
        public bool AddChunk(uint id, int index, ReadOnlySpan<byte> bytes, double now)
        {
            if (!HasBudget(now) || snapshot == null || received == null || id != transfer || (uint)index >= (uint)received.Length)
                return false;

            int offset = index * chunkSize;
            int expected = Math.Min(chunkSize, snapshot.Length - offset);
            if (bytes.Length != expected)
                return false;
            // 重复分块只有在字节完全一致时才视为成功，不能重复扣减剩余块数。
            if (received[index])
                return bytes.SequenceEqual(snapshot.AsSpan(offset, expected));

            bytes.CopyTo(snapshot.AsSpan(offset, expected));
            received[index] = true;
            remaining--;
            return true;
        }

        /// <summary>暂存快照之后的确认帧。下载期间允许先收到后面的帧，安装后仍要从基准帧的下一步依次执行。</summary>
        public bool Buffer(uint step, ReadOnlySpan<OrderedCommand> commands, double now)
        {
            if (!HasBudget(now) || (snapshot == null && !installed) || step <= cursor || step - cursor > (uint)frameWindow)
                return false;
            int slot = Slot(step);
            if (slots[slot].Step == step)
                return false;

            if (commands.Length <= commandsPerFrame)
            {
                commands.CopyTo(commandPool.AsSpan(slot * commandsPerFrame, commands.Length));
                slots[slot] = new BufferedSlot { Step = step, Count = commands.Length };
            }
            else
            {
                slots[slot] = new BufferedSlot { Step = step, Count = -1, Frame = new ConfirmedFrame(step, commands) };
            }
            highestBuffered = Math.Max(highestBuffered, slots[slot].Step);
            bufferedCount++;
            return true;
        }

        public bool Buffer(ConfirmedFrame frame, double now)
        {
            if (!HasBudget(now) || (snapshot == null && !installed) || frame.Step <= cursor || frame.Step - cursor > (uint)frameWindow)
                return false;
            int slot = Slot(frame.Step);
            if (slots[slot].Step == frame.Step)
                return false;

            ReadOnlySpan<OrderedCommand> commands = frame.Commands;
            if (commands.Length <= commandsPerFrame)
            {
                commands.CopyTo(commandPool.AsSpan(slot * commandsPerFrame, commands.Length));
                slots[slot] = new BufferedSlot { Step = frame.Step, Count = commands.Length };
            }
            else
            {
                slots[slot] = new BufferedSlot { Step = frame.Step, Count = -1, Frame = frame };
            }
            highestBuffered = Math.Max(highestBuffered, slots[slot].Step);
            bufferedCount++;
            return true;
        }

        // If all chunks are present and CRC verification fails, the caller reports failure and requests a replacement.
        public bool TryInstall<TRule>(ConfirmedFrameDriver<TRule> driver, double now) where TRule : class, IFixedStepRule
        {
            if (!HasBudget(now) || snapshot == null || remaining != 0 || baseStep < driver.LastStep ||
                SnapshotTransfer.Checksum(snapshot) != crc)
                return false;
            try
            {
                driver.InstallSnapshot(baseStep, snapshot);
            }
            catch (SnapshotRejectedException)
            {
                return false;
            }
            ReleaseTransfer();
            installed = true;
            return true;
        }

        public int Advance<TRule>(ConfirmedFrameDriver<TRule> driver, int budget, double now) where TRule : class, IFixedStepRule
        {
            if (!HasBudget(now) || !installed || driver.LastStep != cursor)
                return 0;
            int count = 0;
            while (count < budget && cursor < uint.MaxValue)
            {
                uint next = cursor + 1;
                int slot = Slot(next);
                if (slots[slot].Step != next)
                    break;
                ReadOnlySpan<OrderedCommand> commands = SlotCommands(slot);
                bool receivedOk = commands.Length <= driver.CommandCapacity
                    ? driver.Receive(next, commands)
                    : driver.Receive(slots[slot].Count < 0 ? slots[slot].Frame : new ConfirmedFrame(next, commands));
                if (!receivedOk || driver.Advance(1) != 1)
                    break;
                cursor = driver.LastStep;
                slots[slot] = default;
                bufferedCount--;
                count++;
            }
            return count;
        }

        // 所有分块到齐且校验通过后才安装快照。安装只恢复到基准帧，客户端还要消费恢复期间缓存的权威帧。
        // 在拥有驱动的线程轮询。只把只读校验交给后台，规则 Load 和表现回调始终留在调用线程。
        private static Task<uint> StartChecksum(byte[] complete)
        {
            try
            {
                return Task.Run(() =>
                {
                    try { return SnapshotTransfer.Checksum(complete); }
                    finally { verificationSlots.Release(); }
                });
            }
            catch
            {
                verificationSlots.Release();
                throw;
            }
        }

        /// <summary>轮询分块校验与状态安装进度。CRC 用于检查快照字节，玩法状态的一致性还需要对照同帧哈希。</summary>
        public SnapshotInstallStatus PollInstallRealtime<TRule>(LockstepClientDriver<TRule> driver, double now,
            bool background = true) where TRule : class, IFixedStepRule =>
            PollInstallRealtime(driver, now, background, null);

        internal SnapshotInstallStatus PollInstallRealtime<TRule>(LockstepClientDriver<TRule> driver, double now,
            bool background, ulong? expectedHash) where TRule : class, IFixedStepRule
        {
            InstallSeconds = InlineChecksumSeconds = 0;
            if (!HasBudget(now) || snapshot == null || baseStep < driver.ConfirmedStep ||
                snapshot.Length != driver.SnapshotSize)
                return SnapshotInstallStatus.Rejected;
            if (remaining != 0) return SnapshotInstallStatus.Pending;
            VerificationPending = true;
            if (background && verification == null)
            {
                if (retiredVerification != null && !retiredVerification.IsCompleted)
                    return SnapshotInstallStatus.Pending;
                retiredVerification = null;
                if (!verificationSlots.Wait(0)) return SnapshotInstallStatus.Pending;
                verification = StartChecksum(snapshot);
                return SnapshotInstallStatus.Pending;
            }
            if (verification != null && !verification.IsCompleted) return SnapshotInstallStatus.Pending;
            long started = Stopwatch.GetTimestamp();
            uint actual = verification?.GetAwaiter().GetResult() ?? SnapshotTransfer.Checksum(snapshot);
            if (verification == null)
                InlineChecksumSeconds = (Stopwatch.GetTimestamp() - started) / (double)Stopwatch.Frequency;
            if (actual != crc)
                return SnapshotInstallStatus.Rejected;

            uint installing = transfer;
            var candidate = snapshot;
            started = Stopwatch.GetTimestamp();
            try
            {
                if (!driver.InstallSnapshot(baseStep, snapshot, awaitCatchUp: true, expectedHash: expectedHash))
                    return SnapshotInstallStatus.Pending;
            }
            catch (SnapshotRejectedException ex) when (ex.InnerException is SnapshotHashMismatchException)
            {
                return SnapshotInstallStatus.HashMismatch;
            }
            catch (SnapshotRejectedException)
            {
                return SnapshotInstallStatus.Rejected;
            }
            finally
            {
                InstallSeconds = (Stopwatch.GetTimestamp() - started) / (double)Stopwatch.Frequency;
            }
            // 安装事件可同步放弃当前下载并开始下一份，旧栈帧不得释放新缓冲。
            if (installing != transfer || candidate != snapshot) return SnapshotInstallStatus.Pending;
            ReleaseTransfer();
            installed = true;
            return SnapshotInstallStatus.Installed;
        }

        public bool TryInstallRealtime<TRule>(LockstepClientDriver<TRule> driver, double now)
            where TRule : class, IFixedStepRule =>
            PollInstallRealtime(driver, now, false) == SnapshotInstallStatus.Installed;

        /// <summary>按本次预算消费连续确认帧，遇到缺口就停下。返回实际推进步数，供调用方分摊追帧开销。</summary>
        public int AdvanceRealtime<TRule>(LockstepClientDriver<TRule> driver, int budget, double now)
            where TRule : class, IFixedStepRule
        {
            if (!HasBudget(now) || !installed || driver.ConfirmedStep != cursor)
                return 0;
            int count = 0;
            while (count < budget && cursor < uint.MaxValue)
            {
                uint next = cursor + 1;
                int slot = Slot(next);
                if (slots[slot].Step != next)
                    break;
                // 回调可能使本次追帧失效，旧调用不能再扣减已清空或重新装填的缓冲。
                uint active = transfer;
                if (!driver.AdvanceRecoveryFrame(next, SlotCommands(slot)) || !installed || active != transfer || cursor != next - 1)
                    break;
                cursor = driver.ConfirmedStep;
                slots[slot] = default;
                bufferedCount--;
                count++;
            }
            return count;
        }

        // 用服务端进度检查追帧是否完成，区分“快照装好了”和“已经追到可以继续实时推进的位置”。
        /// <summary>检查确认游标是否追上服务端进度、暂存帧是否耗尽，并让驱动完成恢复。</summary>
        public bool TryCompleteRealtime<TRule>(LockstepClientDriver<TRule> driver, uint progress, double now)
            where TRule : class, IFixedStepRule
        {
            uint active = transfer;
            if (!HasBudget(now) || !installed || driver.ConfirmedStep != cursor || cursor < progress ||
                bufferedCount != 0 || !driver.CompleteRecovery() || !installed || active != transfer)
                return false;
            installed = false;
            return true;
        }

        // 进度通知可能晚于帧数据。扫描范围要覆盖已收到的最远帧，同时限制向未知区域探查的步数。
        private ulong GapLimit(uint after, uint progress, double now)
        {
            if (!HasBudget(now) || !installed || after != cursor)
                throw new InvalidOperationException("Gap scan requires the installed snapshot cursor.");

            ulong last = Math.Min((ulong)after + (uint)frameWindow, progress);
            return Math.Max(last, highestBuffered);
        }

        // 实时补帧只请求首段缺口。使用宽游标，避免末帧加一时绕回零。
        public bool TryFirstGap(uint after, uint progress, double now, out (uint Start, uint End) gap) =>
            TryNextGap((ulong)after + 1, GapLimit(after, progress, now), out gap);

        private bool TryNextGap(ulong position, ulong last, out (uint Start, uint End) gap)
        {
            while (position <= last && slots[Slot((uint)position)].Step == position) position++;
            if (position > last)
            {
                gap = default;
                return false;
            }
            uint start = (uint)position;
            do { position++; } while (position <= last && slots[Slot((uint)position)].Step != position);
            gap = (start, (uint)(position - 1));
            return true;
        }

        public List<(uint Start, uint End)> FindGaps(uint after, uint progress, double now)
        {
            ulong last = GapLimit(after, progress, now);
            var gaps = new List<(uint, uint)>();
            ulong position = (ulong)after + 1;
            while (TryNextGap(position, last, out var gap))
            {
                gaps.Add(gap);
                position = (ulong)gap.End + 1;
            }
            return gaps;
        }

        private int Slot(uint step) => (int)(step % (uint)frameWindow);

        private void ClearBuffered()
        {
            Array.Clear(slots, 0, slots.Length);
            bufferedCount = 0;
            highestBuffered = 0;
        }

        private ReadOnlySpan<OrderedCommand> SlotCommands(int slot) => slots[slot].Count < 0
            ? slots[slot].Frame.Commands
            : commandPool.AsSpan(slot * commandsPerFrame, slots[slot].Count);

        private struct BufferedSlot
        {
            public uint Step;
            public int Count;
            public ConfirmedFrame Frame;
        }
    }
}
