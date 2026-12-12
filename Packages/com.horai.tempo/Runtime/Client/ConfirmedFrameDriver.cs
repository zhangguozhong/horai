using System;
using System.Diagnostics;
using System.Threading.Tasks;

namespace Horai
{
    // 客户端与权威房间共用规范化状态的 FNV-1a。仅用于一致性比对，不能代替传输鉴权。
    public static class SavedStateHash
    {
        /// <summary>按快照字节顺序计算一致性哈希。相同逻辑状态要写出相同字节，哈希不能代替消息认证。</summary>
        public static ulong Compute(ReadOnlySpan<byte> bytes)
        {
            ulong hash = 14695981039346656037UL;
            foreach (byte value in bytes)
                hash = unchecked((hash ^ value) * 1099511628211UL);
            return hash;
        }
    }

    /// 多个驱动共享同一实例，限制从复制到后台计算结束的任务数与快照载荷。
    /// 拒绝时不排队。Elapsed 为所有已结束任务的累计用时（含复制和线程池等待）。
    public sealed class CapturedHashBudget
    {
        private readonly object gate = new object();
        private int active, peakTasks;
        private long bytes, peakBytes, rejected, completed, failed, ticks;

        public int MaxTasks { get; }
        public long MaxBytes { get; }

        public CapturedHashBudget(int maxTasks, long maxBytes)
        {
            if (maxTasks < 1) throw new ArgumentOutOfRangeException(nameof(maxTasks));
            if (maxBytes < 1) throw new ArgumentOutOfRangeException(nameof(maxBytes));
            MaxTasks = maxTasks;
            MaxBytes = maxBytes;
        }

        public (int ActiveTasks, long ActiveBytes, int PeakTasks, long PeakBytes,
            long Rejected, long Completed, long Failed, TimeSpan Elapsed) Diagnostics
        {
            get
            {
                lock (gate)
                    return (active, bytes, peakTasks, peakBytes, rejected, completed, failed,
                        TimeSpan.FromTicks((long)(ticks * (double)TimeSpan.TicksPerSecond / Stopwatch.Frequency)));
            }
        }

        internal void RejectBusy()
        {
            lock (gate) rejected++;
        }

        internal bool TryDispatch(ReadOnlySpan<byte> source, out Task<ulong> task)
        {
            int size = source.Length;
            lock (gate)
            {
                if (active >= MaxTasks || size > MaxBytes - bytes)
                {
                    rejected++;
                    task = null!;
                    return false;
                }
                active++;
                bytes += size;
                peakTasks = Math.Max(peakTasks, active);
                peakBytes = Math.Max(peakBytes, bytes);
            }

            long start = Stopwatch.GetTimestamp();
            try
            {
                byte[] copy = source.ToArray();
                task = Task.Run(() =>
                {
                    bool success = false;
                    try
                    {
                        ulong hash = SavedStateHash.Compute(copy);
                        success = true;
                        return hash;
                    }
                    finally
                    {
                        // 即使宿主已丢弃驱动或从不取回结果，也必须归还额度。
                        copy = null!;
                        Finish(size, start, success);
                    }
                });
                return true;
            }
            catch
            {
                Finish(size, start, false);
                throw;
            }
        }

        private void Finish(int size, long start, bool success)
        {
            long elapsed = Stopwatch.GetTimestamp() - start;
            lock (gate)
            {
                active--;
                bytes -= size;
                ticks += elapsed;
                if (success) completed++;
                else failed++;
            }
        }
    }

    internal sealed class SnapshotHashMismatchException : InvalidOperationException { }

    internal sealed class SnapshotRejectedException : InvalidOperationException
    {
        internal SnapshotRejectedException(Exception cause)
            : base("Snapshot rejected. Restored the previous checkpoint.", cause) { }
    }

    public sealed class SnapshotRollbackException : InvalidOperationException
    {
        internal SnapshotRollbackException(Exception cause)
            : base("Snapshot recovery cannot safely continue. Discard this driver.", cause) { }
    }

    public sealed class ConfirmedFrameDriver<TRule> where TRule : class, IFixedStepRule
    {
        private readonly TRule rule;
        private readonly PendingFrame[] pending;
        private readonly OrderedCommand[] bufferedCommands;
        private readonly int commandsPerFrame;
        private readonly SnapshotRingBuffer snapshots;
        private bool hasCapturedHash;
        private ulong capturedHash;
        private readonly byte[] hashBuffer;
        private bool failed;

        internal SnapshotRollbackException StopAfterSnapshotFailure(Exception cause)
        {
            failed = true;
            return new SnapshotRollbackException(cause);
        }

        private void EnsureUsable()
        {
            if (failed)
                throw new InvalidOperationException("Driver stopped after an unrecoverable rule or snapshot failure. Discard this driver.");
        }

        public uint LastStep { get; private set; }
        public int ContiguousSteps { get; private set; }
        public uint HighestReceivedStep { get; private set; }
        internal int CommandCapacity => commandsPerFrame;

        public ConfirmedFrameDriver(TRule rule, int snapshotCapacity, int receiveWindow, int commandsPerFrame = 0)
        {
            this.rule = rule ?? throw new ArgumentNullException(nameof(rule));
            if (receiveWindow < 1 || commandsPerFrame < 0)
                throw new ArgumentOutOfRangeException(nameof(receiveWindow));

            snapshots = new SnapshotRingBuffer(snapshotCapacity, rule.SnapshotSize);
            pending = new PendingFrame[receiveWindow];
            this.commandsPerFrame = commandsPerFrame;
            bufferedCommands = new OrderedCommand[checked(receiveWindow * commandsPerFrame)];
            hashBuffer = new byte[rule.SnapshotSize];
            snapshots.Capture(0, rule);
        }

        public bool Receive(ConfirmedFrame frame)
        {
            if (!CanReceive(frame.Step, out int slot))
                return false;
            pending[slot] = new PendingFrame { Step = frame.Step, Frame = frame, Count = -1 };
            RecordArrival(frame.Step);
            return true;
        }

        // Copies the transport's borrowed command span directly into the preallocated receive ring.
        // 网络层的命令缓冲可被下一个包覆盖；把有效帧复制到接收环，等待前面缺失的帧补齐。
        /// <summary>只缓存指定步的有序命令。后面的帧可以先到，但必须等中间缺口补齐后才能连续执行。</summary>
        public bool Receive(uint step, ReadOnlySpan<OrderedCommand> commands)
        {
            if (!CanReceive(step, out int slot) || commands.Length > commandsPerFrame)
                return false;
            commands.CopyTo(bufferedCommands.AsSpan(slot * commandsPerFrame, commands.Length));
            pending[slot] = new PendingFrame { Step = step, Count = commands.Length };
            RecordArrival(step);
            return true;
        }

        public ReadOnlySpan<OrderedCommand> NextCommands
        {
            get
            {
                EnsureUsable();
                return ContiguousSteps == 0 ? ReadOnlySpan<OrderedCommand>.Empty : Commands(Slot(LastStep + 1));
            }
        }

        // 只消费从 LastStep 之后连续到达的帧。每步把这一帧的有序命令交给规则，再保存该步结束后的状态。
        /// <summary>在本次预算内连续执行已收齐的帧，返回实际推进步数。遇到缺帧就停，空命令帧仍可执行。</summary>
        public int Advance(int maxSteps)
        {
            EnsureUsable();
            if (maxSteps <= 0)
                return 0;
            int count = maxSteps < ContiguousSteps ? maxSteps : ContiguousSteps;
            for (int i = 0; i < count; i++)
            {
                uint next = LastStep + 1;
                int slot = Slot(next);
                try
                {
                    rule.Step(next, Commands(slot));
                    snapshots.Capture(next, rule);
                }
                catch
                {
                    // Step 可能已修改规则，Save 也可能已覆盖唯一的检查点，不能重试该帧。
                    failed = true;
                    throw;
                }
                hasCapturedHash = false;
                pending[slot] = default;
                LastStep = next;
                ContiguousSteps--;
            }
            return count;
        }

        /// <summary>把当前确认态复制到另一个规则实例。预测从这个起点重新计算，不能共享可变状态。</summary>
        public void CopyLatestStateTo(IFixedStepRule destination)
        {
            EnsureUsable();
            snapshots.TryLoad(LastStep, destination);
        }

        // Caller supplies the confirmed frames after the restored checkpoint again.
        // 恢复到指定步结束时的规则状态；调用方还需重新提供之后的确认帧，才能重建后续状态。
        public void Restore(uint step)
        {
            EnsureUsable();
            bool loaded;
            try
            {
                loaded = snapshots.TryLoad(step, rule);
            }
            catch (Exception restoreError)
            {
                RollbackToLastStep(restoreError);
                throw;
            }
            if (!loaded)
                throw new InvalidOperationException("Checkpoint no longer available.");

            snapshots.InvalidateAfter(step);
            hasCapturedHash = false;
            discardSample = true;
            ResetQueue(step);
        }

        public void InstallSnapshot(uint step, ReadOnlySpan<byte> state) =>
            InstallSnapshot(step, state, null);

        internal void InstallSnapshot(uint step, ReadOnlySpan<byte> state, ulong? expectedHash)
        {
            EnsureUsable();
            if (state.Length != rule.SnapshotSize)
                throw new ArgumentException("Unexpected snapshot format length.", nameof(state));

            // Keep the current checkpoint intact even when the ring only holds one step.
            // Stage the canonical bytes before publishing anything: Load and Save can both throw.
            try
            {
                rule.Load(state);
                rule.Save(hashBuffer);
                // 只校验规则规范化后的字节，失败时仍可从原检查点完整回滚。
                if (expectedHash.HasValue && SavedStateHash.Compute(hashBuffer) != expectedHash.Value)
                    throw new SnapshotHashMismatchException();
            }
            catch (Exception installError)
            {
                RollbackToLastStep(installError);
                throw new SnapshotRejectedException(installError);
            }

            snapshots.ReplaceAll(step, hashBuffer);
            hasCapturedHash = false;
            discardSample = true;
            ResetQueue(step);
        }

        // 安装候选状态失败后，尝试恢复最近的有效状态。恢复本身失败时必须停止使用这个世界。
        private void RollbackToLastStep(Exception cause)
        {
            try
            {
                if (!snapshots.TryLoad(LastStep, rule))
                    throw new InvalidOperationException("Missing confirmed checkpoint.");
            }
            catch (Exception rollbackError)
            {
                throw StopAfterSnapshotFailure(new AggregateException(cause, rollbackError));
            }
        }

        public ulong StateHash()
        {
            EnsureUsable();
            try
            {
                rule.Save(hashBuffer);
            }
            catch
            {
                failed = true;
                throw;
            }
            return SavedStateHash.Compute(hashBuffer);
        }

        // 在线采样使用刚保存的确认帧；主动查询 StateHash 仍重新读取规则实例。
        public ulong CapturedStateHash()
        {
            EnsureUsable();
            // 只缓存不可变确认快照。同帧重装和恢复也会失效，不能只比较帧号。
            if (!hasCapturedHash)
            {
                capturedHash = SavedStateHash.Compute(snapshots.ReadCaptured(LastStep));
                hasCapturedHash = true;
            }
            return capturedHash;
        }

        // 可选诊断采样。调用均在驱动线程，工作线程只读独立副本，不能持有环形槽。
        // 最多一份未取走的结果。恢复即使落在同帧也要丢弃旧任务，完成前不得重用副本。
        private Task<ulong> sample = null!;
        private byte[] sampleBytes = null!;
        private bool discardSample;
        private uint sampleStep;

        public bool TryStartCapturedHash()
        {
            EnsureUsable();
            if (sample != null && (!discardSample || !sample.IsCompleted)) return false;
            sampleBytes ??= new byte[hashBuffer.Length];
            snapshots.ReadCaptured(LastStep).CopyTo(sampleBytes);
            sampleStep = LastStep;
            discardSample = false;
            sample = Task.Run(ComputeSample);
            return true;
        }

        public bool TryStartCapturedHash(CapturedHashBudget budget)
        {
            EnsureUsable();
            if (budget == null) throw new ArgumentNullException(nameof(budget));
            if (sample != null && (!discardSample || !sample.IsCompleted))
            {
                budget.RejectBusy();
                return false;
            }
            // 从无预算模式切换时释放原有复用副本。
            sampleBytes = null!;
            if (!budget.TryDispatch(snapshots.ReadCaptured(LastStep), out var task)) return false;
            sampleStep = LastStep;
            discardSample = false;
            sample = task;
            return true;
        }

        private ulong ComputeSample() => SavedStateHash.Compute(sampleBytes);

        /// <summary>取回异步哈希和采集时的帧号。后台任务结束时游戏可能已推进，不能拿当前帧号给结果配对。</summary>
        public bool TryTakeCapturedHash(out uint step, out ulong hash)
        {
            EnsureUsable();
            step = 0;
            hash = 0;
            if (sample == null || !sample.IsCompleted) return false;
            var completed = sample;
            sample = null!;
            if (discardSample) return false;
            hash = completed.GetAwaiter().GetResult();
            step = sampleStep;
            return true;
        }

        internal uint EndOfMissingGap(uint startStep, int maxSteps, uint knownSealedThrough)
        {
            if (maxSteps <= 1 || startStep <= LastStep)
                return startStep;
            uint ceiling = HighestReceivedStep > startStep
                ? HighestReceivedStep - 1
                : knownSealedThrough;
            if (ceiling <= startStep)
                return startStep;
            ulong windowEnd = (ulong)LastStep + (uint)pending.Length;
            if (ceiling > windowEnd)
                ceiling = (uint)windowEnd;
            ulong batchEnd = (ulong)startStep + (uint)(maxSteps - 1);
            if (ceiling > batchEnd)
                ceiling = (uint)batchEnd;
            uint end = startStep;
            while (end < ceiling)
            {
                uint candidate = end + 1;
                if (pending[Slot(candidate)].Step == candidate)
                    break;
                end = candidate;
            }
            return end;
        }

        private int Slot(uint step) => (int)(step % (uint)pending.Length);

        private bool CanReceive(uint step, out int slot)
        {
            EnsureUsable();
            slot = Slot(step);
            return step > LastStep && step - LastStep <= (uint)pending.Length && pending[slot].Step != step;
        }

        private ReadOnlySpan<OrderedCommand> Commands(int slot) => pending[slot].Count < 0
            ? pending[slot].Frame.Commands
            : bufferedCommands.AsSpan(slot * commandsPerFrame, pending[slot].Count);

        private void RecordArrival(uint step)
        {
            if (step > HighestReceivedStep)
                HighestReceivedStep = step;
            while ((ulong)LastStep + (uint)ContiguousSteps < uint.MaxValue)
            {
                uint expected = LastStep + (uint)ContiguousSteps + 1;
                if (pending[Slot(expected)].Step != expected)
                    break;
                ContiguousSteps++;
            }
        }

        private void ResetQueue(uint step)
        {
            LastStep = HighestReceivedStep = step;
            ContiguousSteps = 0;
            Array.Clear(pending, 0, pending.Length);
        }

        private struct PendingFrame
        {
            public uint Step;
            public int Count;
            public ConfirmedFrame Frame;
        }
    }
}
