#nullable enable
using Horai;
using System;
using System.Collections.Generic;
using ShareKey = System.ValueTuple<string, string, uint, uint>;

namespace Horai.Server
{
    // 在同一宿主的发送器之间复用。每个传输占一个名额，载荷按实际副本数计费。
    public sealed class SnapshotSendBudget
    {
        private readonly Dictionary<ShareKey, Payload> shared = new Dictionary<ShareKey, Payload>();
        private long reservedBytes, rejections;
        private int activeTransfers;

        public long MaxBytes { get; }
        public int MaxTransfers { get; }
        public long ReservedBytes { get { lock (shared) return reservedBytes; } }
        public int ActiveTransfers { get { lock (shared) return activeTransfers; } }
        public long Rejections { get { lock (shared) return rejections; } }

        private readonly int maxChunks, perSender;
        private int chunks;
        internal sealed class Counter { internal int Count; }
        public int OutstandingChunks { get { lock (shared) return chunks; } }

        public SnapshotSendBudget(long maxBytes, int maxTransfers)
            : this(maxBytes,maxTransfers,int.MaxValue,int.MaxValue) { }

        public SnapshotSendBudget(long maxBytes, int maxTransfers, int maxChunks, int perSender)
        {
            if (maxChunks < 1 || perSender < 1) throw new ArgumentOutOfRangeException();
            this.maxChunks = maxChunks;
            this.perSender = perSender;
            if (maxBytes < 1) throw new ArgumentOutOfRangeException(nameof(maxBytes));
            if (maxTransfers < 1) throw new ArgumentOutOfRangeException(nameof(maxTransfers));
            MaxBytes = maxBytes;
            MaxTransfers = maxTransfers;
        }

        internal sealed class Payload
        {
            internal readonly ShareKey? Key;
            internal readonly int Length;
            internal ReadOnlyMemory<byte> Bytes { get; private set; }
            internal uint Crc { get; private set; }
            internal int References;
            private bool completed;
            internal object? Source;

            internal Payload(ShareKey? key, int length)
            {
                Key = key;
                Length = length;
            }

            internal Payload(ShareKey? key, ReadOnlySpan<byte> world) : this(key, world.Length) => Prepare(world);

            // 先在共享表登记占用，耗时复制与校验仅阻塞相同键的读者。异常也必须唤醒全部读者。
            internal void Prepare(ReadOnlySpan<byte> world)
            {
                try
                {
                    var copy = world.ToArray();
                    Crc = SnapshotTransfer.Checksum(copy);
                    Bytes = copy;
                }
                finally
                {
                    lock (this)
                    {
                        completed = true;
                        System.Threading.Monitor.PulseAll(this);
                    }
                }
            }

            internal bool Matches(ReadOnlySpan<byte> world, object? source)
            {
                if (Length != world.Length) return false;
                lock (this)
                    while (!completed) System.Threading.Monitor.Wait(this);
                return (source != null && ReferenceEquals(Source, source) && Bytes.Length == Length) || world.SequenceEqual(Bytes.Span);
            }
        }

        internal Payload? Acquire(ShareKey? key, ReadOnlySpan<byte> world, object? source)
        {
            Payload payload;
            bool create;
            lock (shared)
            {
                if (activeTransfers == MaxTransfers) return Reject();
                if (key.HasValue && shared.TryGetValue(key.Value, out var existing))
                {
                    payload = existing;
                    create = false;
                }
                else
                {
                    if (world.Length > MaxBytes - reservedBytes) return Reject();
                    payload = new Payload(key, world.Length) { Source = source };
                    if (key.HasValue) shared.Add(key.Value, payload);
                    reservedBytes += world.Length;
                    create = true;
                }
                activeTransfers++;
                payload.References++;
            }
            bool accepted = false;
            try
            {
                if (create) payload.Prepare(world);
                else if (!payload.Matches(world, source))
                {
                    lock (shared) return Reject();
                }
                accepted = true;
                return payload;
            }
            finally
            {
                if (!accepted) Release(payload);
            }
        }

        private Payload? Reject()
        {
            rejections++;
            return null;
        }

        internal void RetainChunk(Payload payload, Counter owner)
        {
            lock (shared)
            {
                if (chunks >= maxChunks || owner.Count >= perSender)
                {
                    rejections++;
                    throw new InvalidOperationException("Snapshot chunk queue full");
                }
                checked { payload.References++; }
                chunks++;
                owner.Count++;
            }
        }

        internal void Release(Payload payload, Counter? owner = null)
        {
            lock (shared)
            {
                if (owner == null) activeTransfers--;
                else { chunks--; owner.Count--; }
                if (--payload.References != 0) return;
                if (payload.Key.HasValue) shared.Remove(payload.Key.Value);
                reservedBytes -= payload.Length;
            }
        }
    }

    /// <summary>异步发送期间持有预算，传输完成或取消且不再持有内存后释放。</summary>
    public sealed class SnapshotChunkLease : IDisposable
    {
        private readonly SnapshotSendBudget? budget;
        private SnapshotSendBudget.Payload? payload;
        public ReadOnlyMemory<byte> Bytes { get; private set; }
        private readonly SnapshotSendBudget.Counter owner;
        internal SnapshotChunkLease(SnapshotSendBudget.Counter owner, SnapshotSendBudget? budget, SnapshotSendBudget.Payload payload, ReadOnlyMemory<byte> bytes)
        {
            this.owner = owner;
            budget?.RetainChunk(payload, owner);
            this.budget = budget;
            this.payload = payload;
            Bytes = bytes;
        }
        public void Dispose()
        {
            var value = System.Threading.Interlocked.Exchange(ref payload, null);
            if (value == null) return;
            Bytes = default;
            budget?.Release(value, owner);
        }
    }

    // One sender per recipient. Its transport calls Complete only after recovery has caught up.
    public sealed class SingleInFlightSnapshotSender : IDisposable
    {
        private readonly int maxSnapshotLength;
        private readonly int maxFailures;
        private readonly int maxChunkBytes;
        private readonly double timeout;
        private readonly object gate = new object();
        private readonly SnapshotSendBudget? budget;
        private SnapshotSendBudget.Payload? snapshot;
        private SnapshotTransfer active;
        private double? deadline;
        private int failures;
        private uint nextId;

        public SingleInFlightSnapshotSender(int maxSnapshotLength, int maxFailures, double timeout, int maxChunkBytes = 1024)
        {
            if (maxSnapshotLength < 1 || maxFailures < 1 || maxChunkBytes < 1 || maxChunkBytes > 1024 || !(timeout > 0) || double.IsInfinity(timeout))
                throw new ArgumentOutOfRangeException(nameof(maxSnapshotLength));

            this.maxSnapshotLength = maxSnapshotLength;
            this.maxFailures = maxFailures;
            this.timeout = timeout;
            this.maxChunkBytes = maxChunkBytes;
        }

        public SingleInFlightSnapshotSender(int maxSnapshotLength, int maxFailures, double timeout,
            SnapshotSendBudget budget, int maxChunkBytes = 1024)
            : this(maxSnapshotLength, maxFailures, timeout, maxChunkBytes)
        {
            this.budget = budget ?? throw new ArgumentNullException(nameof(budget));
        }

        private Action? validate;
        private bool disposed, expired;
        public int RetainedBytes { get { lock (gate) return snapshot?.Bytes.Length ?? 0; } }

        // 传输暂停时宿主也应定期调用。已超时的恢复组不会因时钟回退重新开放。
        public bool Expire(double now)
        {
            lock (gate)
            {
                if (double.IsNaN(now) || double.IsInfinity(now)) throw new ArgumentOutOfRangeException(nameof(now));
                if (disposed || expired || !deadline.HasValue || now < deadline.Value) return false;
                expired = true;
                Release();
                return true;
            }
        }

        public bool HasBudget(double now)
        {
            lock (gate)
            {
                Expire(now);
                return !disposed && !expired && failures < maxFailures && nextId != uint.MaxValue;
            }
        }

        private void Release()
        {
            if (snapshot != null) budget?.Release(snapshot);
            validate = null;
            snapshot = null;
            active = default;
        }

        // 单次取消保留原组的截止时间和失败次数，换组才重置预算。传输号永不复用。
        public bool CancelTransfer(uint id)
        {
            lock (gate)
            {
                if (snapshot == null || id != active.Id) return false;
                Release();
                return true;
            }
        }

        /// <summary>结束整组恢复并清空超时和失败计数。同一次恢复的分块重试应沿用原预算。</summary>
        public void ResetRecoveryGroup()
        {
            lock (gate)
            {
                Release();
                deadline = null;
                failures = 0;
                expired = false;
            }
        }

        public void Dispose()
        {
            lock (gate)
            {
                disposed = true;
                ResetRecoveryGroup();
            }
        }

        // 一次只允许一个快照传输占用发送状态。客户端按 ID 取分块，过期 ID 不能引用后来生成的快照。
        public bool TryBegin(uint step, ReadOnlySpan<byte> world, double now, out SnapshotTransfer transfer)
        {
            return Begin(null, step, world, now, out transfer);
        }

        // 只用于宿主已授权同一可见范围的公共内容。私有快照始终使用 TryBegin。
        public bool TryBeginShared(string roomId, string visibilityScope, uint step, uint version,
            ReadOnlySpan<byte> world, double now, out SnapshotTransfer transfer)
        {
            return BeginShared(roomId, visibilityScope, step, version, world, now, out transfer, null);
        }

        internal bool BeginShared(string roomId, string visibilityScope, uint step, uint version,
            ReadOnlySpan<byte> world, double now, out SnapshotTransfer transfer, Action? check, object? source = null)
        {
            if (budget == null) throw new InvalidOperationException("Sharing requires a snapshot send budget.");
            if (string.IsNullOrWhiteSpace(roomId)) throw new ArgumentException(nameof(roomId));
            if (string.IsNullOrWhiteSpace(visibilityScope)) throw new ArgumentException(nameof(visibilityScope));
            return Begin((roomId, visibilityScope, step, version), step, world, now, out transfer, check, source);
        }

        internal bool Begin(ShareKey? key, uint step, ReadOnlySpan<byte> world, double now, out SnapshotTransfer transfer, Action? check = null, object? source = null)
        {
            lock (gate)
            {
                bool allowed = HasBudget(now);
                transfer = active;
                if (snapshot != null || !allowed || world.Length < 1 || world.Length > maxSnapshotLength)
                    return false;

                int count = 1 + (world.Length - 1) / maxChunkBytes;
                if (count > ushort.MaxValue)
                    return false;

                snapshot = budget == null ? new SnapshotSendBudget.Payload(null, world) : budget.Acquire(key, world, source);
                if (snapshot == null) return false;
                validate = check;
                deadline ??= now + timeout;
                uint id = checked(++nextId);
                transfer = active = new SnapshotTransfer(id, step, snapshot.Crc, snapshot.Bytes.Length, count);
                return true;
            }
        }

        private readonly SnapshotSendBudget.Counter chunkOwner = new SnapshotSendBudget.Counter();
        /// <summary>异步发送时保留租约，直到传输层不再读取这块内存再释放，包括取消和异常路径。</summary>
        public SnapshotChunkLease LeaseChunk(uint id, int index, double now)
        {
            lock (gate)
            {
                var bytes = ReadChunk(id, index, now);
                return new SnapshotChunkLease(chunkOwner, budget, snapshot!, bytes);
            }
        }

        public ReadOnlyMemory<byte> ReadChunk(uint id, int index, double now)
        {
            lock (gate)
            {
                Expire(now);
                return ReadChunk(id, index);
            }
        }

        // 兼容旧传输，由外层驱动 Expire。已交给传输层的内存由传输层释放引用。
        public ReadOnlyMemory<byte> ReadChunk(uint id, int index)
        {
            lock (gate)
            {
                if (snapshot == null || id != active.Id || (uint)index >= (uint)active.ChunkCount)
                    throw new ArgumentException("Unknown snapshot chunk.");

                // 失租后即使已取得传输 ID 也不得续读。已交给网络层的内存由宿主撤销。
                try { validate?.Invoke(); }
                catch { Release(); throw; }
                int stride = 1 + (active.Length - 1) / active.ChunkCount;
                int offset = index * stride;
                return snapshot.Bytes.Slice(offset, Math.Min(stride, active.Length - offset));
            }
        }

        public bool Fail(uint id, double now)
        {
            lock (gate)
            {
                if (snapshot == null || id != active.Id)
                    return false;
                Release();
                failures++;
                return HasBudget(now);
            }
        }

        /// <summary>按传输标识确认本轮发送完成。旧传输迟到的完成通知不能释放新传输的快照。</summary>
        public bool Complete(uint id)
        {
            lock (gate)
            {
                if (snapshot == null || id != active.Id)
                    return false;
                ResetRecoveryGroup();
                return true;
            }
        }
    }
}
