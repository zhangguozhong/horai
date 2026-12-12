using System;

namespace Horai.Server
{
    public enum RoomPhase { Waiting, Running, Idle, Draining, Retained, Closed, Closing }

    // 宿主用共享可信时间记录阶段，写入时同时检查任期、版本及不可逆的 Closed 标记。
    public interface IRoomContinuity : IRoomLease
    {
        DateTimeOffset UtcNow { get; }
        RoomStage? ReadStage(string match);
        bool TrySaveStage(string match, long revision, RoomStage stage);
    }

    public readonly struct RoomStage
    {
        public readonly RoomPhase Phase;
        public readonly DateTimeOffset Since;
        public RoomStage(RoomPhase phase, DateTimeOffset since) { Phase = phase; Since = since; }
    }

    // 由房间邮箱串行调用。宿主提供单调时间、实际推进、在途工作和持久化结算检查。
    public sealed class RoomLifecycle
    {
        public const int MaxCatchUpSteps = 4;
        private readonly int rate;
        private readonly TimeSpan idle, retention;
        private readonly Func<bool> needsDrain, tryClose;
        private readonly Func<int, int> advanceBatch;
        private readonly int batchLimit = MaxCatchUpSteps;
        private TimeSpan last, emptySince, retainedSince, retryAt;
        private long accumulated, idleDebt;
        private bool exhausted;

        // 接管只从新节点首轮轮询开始计时。没有在线者时也必须检查未封帧命令与外部排空任务。
        private bool restoredRetention;
        internal void ResumeIdle(TimeSpan now, TimeSpan age)
        {
            Phase = RoomPhase.Idle;
            last = now;
            emptySince = now - (age > idle ? idle : age);
        }

        internal void ResumeRetention(TimeSpan now, TimeSpan age)
        {
            Phase = RoomPhase.Retained;
            last = now;
            retryAt = now;
            restoredRetention = true;
            retainedSince = now - (age > retention ? retention : age);
        }

        // 已保存关闭意图的房间只需继续收尾，恢复后不能重新开放输入。
        internal void ResumeClosing(TimeSpan now)
        {
            Phase = RoomPhase.Closing;
            last = retryAt = now;
        }

        internal void ResumeVacant(TimeSpan now)
        {
            if (now < last || Phase != RoomPhase.Waiting) throw new InvalidOperationException();
            last = now;
            Phase = RoomPhase.Draining;
        }

        internal void EndSteps(TimeSpan now)
        {
            if (exhausted) return;
            exhausted = true;
            Phase = RoomPhase.Retained;
            if (!restoredRetention) retainedSince = retryAt = now;
            accumulated = idleDebt = 0;
        }

        public RoomPhase Phase { get; private set; }
        public long DebtSteps => accumulated / TimeSpan.TicksPerSecond;
        public long PeakDebtSteps { get; private set; }

        // 连续三轮仍有整帧欠账时暂停新准入，追平后立即恢复。
        public long SustainedDebtPolls { get; private set; }
        public long PeakSustainedDebtPolls { get; private set; }
        public bool IsOverloaded => SustainedDebtPolls >= 3;

        public RoomLifecycle(int rate, TimeSpan idle, TimeSpan retention, Func<bool> advance,
            Func<bool> needsDrain, Func<bool> tryClose)
            : this(rate, idle, retention, _ => advance() ? 1 : 0, needsDrain, tryClose)
        {
            if (advance == null) throw new ArgumentNullException(nameof(advance));
            batchLimit = 1;
        }

        // 返回已提交的连续帧数。部分提交时立即结束本轮，剩余欠账留到下轮。
        public RoomLifecycle(int rate, TimeSpan idle, TimeSpan retention, Func<int, int> advanceBatch,
            Func<bool> needsDrain, Func<bool> tryClose)
        {
            if (rate <= 0) throw new ArgumentOutOfRangeException(nameof(rate));
            if (idle < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(idle));
            if (retention < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(retention));
            this.rate = rate;
            this.idle = idle;
            this.retention = retention;
            this.advanceBatch = advanceBatch ?? throw new ArgumentNullException(nameof(advanceBatch));
            this.needsDrain = needsDrain ?? throw new ArgumentNullException(nameof(needsDrain));
            this.tryClose = tryClose ?? throw new ArgumentNullException(nameof(tryClose));
        }

        // 按整数累计不足一步的时间。邮箱忙或推进失败时，下次继续偿还，绝不跳帧。
        /// <summary>将两次轮询的时间差换算为应推进的步数。单轮追帧设有上限，剩余工作留给后续轮询。</summary>
        public int Poll(TimeSpan now, bool occupied)
        {
            if (now < last) throw new ArgumentOutOfRangeException(nameof(now));
            var elapsed = now - last;
            last = now;
            if (exhausted) occupied = false;
            // 到期优先于重连。回调失败或抛异常都不能再次恢复运行。
            if (Phase == RoomPhase.Retained && now - retainedSince >= retention)
                Phase = RoomPhase.Closing;
            if (Phase == RoomPhase.Closing)
            {
                if (now >= retryAt)
                {
                    retryAt = now + TimeSpan.FromSeconds(1);
                    if (tryClose()) Phase = RoomPhase.Closed;
                }
                return 0;
            }
            if (Phase == RoomPhase.Waiting || Phase == RoomPhase.Closed || Phase == RoomPhase.Retained)
            {
                if (!occupied || Phase == RoomPhase.Closed) return 0;
                // 恢复时从冻结帧继续，不补算保留期。
                elapsed = TimeSpan.Zero;
            }

            if (occupied)
            {
                restoredRetention = false;
                Phase = RoomPhase.Running;
                idleDebt = 0;
            }
            else if (Phase == RoomPhase.Running)
            {
                emptySince = now;
                Phase = RoomPhase.Idle;
            }
            // 积压跨过空闲截止点时，截止前的帧必须补完。截止后仅在仍有在途工作时计时。
            if (Phase == RoomPhase.Idle && now - emptySince >= idle)
            {
                var overdue = now - emptySince - idle;
                accumulated = checked(accumulated + (elapsed - overdue).Ticks * rate);
                idleDebt = DebtSteps;
                elapsed = overdue;
                Phase = RoomPhase.Draining;
            }
            if (Phase != RoomPhase.Draining || needsDrain())
                accumulated = checked(accumulated + elapsed.Ticks * rate);
            PeakDebtSteps = Math.Max(PeakDebtSteps, DebtSteps);
            int steps = 0;
            try
            {
                while (true)
                {
                    // 清完在途工作立即冻结，保留期结束后需确认结算完成才能释放房间。
                    if (Phase == RoomPhase.Draining && idleDebt == 0 && !needsDrain())
                    {
                        Phase = RoomPhase.Retained;
                        retainedSince = retryAt = now;
                        accumulated = 0;
                        break;
                    }
                    if (steps == MaxCatchUpSteps || DebtSteps == 0) break;
                    int requested = (int)Math.Min(DebtSteps, Math.Min(batchLimit, MaxCatchUpSteps - steps));
                    // 截止前可成批推进，截止后每帧检查在途工作，防止越过冻结点。
                    if (Phase == RoomPhase.Draining)
                        requested = idleDebt == 0 ? 1 : (int)Math.Min(requested, idleDebt);
                    int committed = advanceBatch(requested);
                    if (committed < 0 || committed > requested)
                        throw new InvalidOperationException("Invalid committed step count.");
                    if (exhausted) { steps += committed; break; }
                    accumulated -= committed * TimeSpan.TicksPerSecond;
                    if (idleDebt > 0) idleDebt -= committed;
                    steps += committed;
                    if (committed < requested) break;
                }
            }
            finally
            {
                SustainedDebtPolls = DebtSteps == 0 ? 0 : SustainedDebtPolls + 1;
                PeakSustainedDebtPolls = Math.Max(PeakSustainedDebtPolls, SustainedDebtPolls);
            }
            return steps;
        }
    }
}
