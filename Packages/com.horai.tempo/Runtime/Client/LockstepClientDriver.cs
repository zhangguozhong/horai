#nullable enable
using System;
using System.Runtime.InteropServices;

namespace Horai
{
    // Called by the room's owning thread. Packet handlers enqueue; Update owns simulation time.
    /// <summary>驱动两条时间线。确认态只执行连续权威帧，预测态可提前展示本地操作，发现差异时从确认态重演。</summary>
    public sealed class LockstepClientDriver<TRule> where TRule : class, IFixedStepRule
    {
        private const double RepairInterval = 0.1;
        private const double Epsilon = 1e-9;
        private readonly ConfirmedFrameDriver<TRule> authority;
        private readonly TRule? prediction;
        private readonly JitterBufferController buffer;
        private readonly Func<uint, bool>? sendRepair;
        private readonly Func<uint, uint, bool>? sendRepairRange;
        private readonly int predictLimit, stepBudget, maxCommands, playbackWindow;
        private readonly double fixedStep;
        private readonly LocalInput[] localInputs;
        private readonly OrderedCommand[] predictionCommands;
        private readonly InputRuling[] settledInputs;
        private int localInputCount, settledCursor;
        private double credit, predictionCredit, lastRepair = double.NegativeInfinity;
        private uint sealedThrough;
        private double latestSealTime;
        private uint scheduleStep;
        private double scheduleSealTime;
        private bool started;
        private bool recoveryPending;
        private bool receiveWindowExceeded;

        public ClockSyncFilter Clock { get; } = new ClockSyncFilter();
        internal int SnapshotSize { get; }
        public uint ConfirmedStep => authority.LastStep;
        public ulong StateHash() => authority.StateHash();
        // 诊断单独轮询，禁止以异步结果替代权威校验或安装前的同步检查。
        public bool TryStartCapturedHash() => authority.TryStartCapturedHash();
        public bool TryStartCapturedHash(CapturedHashBudget budget) => authority.TryStartCapturedHash(budget);
        public bool TryTakeCapturedHash(out uint step, out ulong hash) => authority.TryTakeCapturedHash(out step, out hash);
        internal ulong CapturedStateHash() => authority.CapturedStateHash();
        public uint PredictedStep { get; private set; }
        public int BufferedSteps => authority.ContiguousSteps;
        public JitterBufferMode BufferMode { get; private set; }
        public bool RecoveryPending => recoveryPending;
        public int RollbackCount { get; private set; }
        public double InterpolationAlpha => Math.Min(1, credit / fixedStep);

        internal Action<Exception>? CallbackError { get; set; }
        private int advanceDepth;
        private bool cancelled;

        // 同步回调可能嵌套进入驱动。取消要传递到最外层调用，退出后允许下一代连接重新恢复。
        internal void CancelAdvance()
        {
            if (advanceDepth != 0) cancelled = true;
        }

        private readonly struct AdvanceScope : IDisposable
        {
            private readonly LockstepClientDriver<TRule> owner;

            public AdvanceScope(LockstepClientDriver<TRule> owner)
            {
                this.owner = owner;
                owner.advanceDepth++;
            }

            public void Dispose()
            {
                if (--owner.advanceDepth == 0) owner.cancelled = false;
            }
        }

        private readonly SafeSignal snapshotRequired;
        private readonly SafeSignal<uint> predictionReplaying;
        private readonly SafeSignal predictionReplayed;
        private readonly SafeSignal<uint> confirmedFrameApplied;
        private readonly SafeSignal<uint> predictedFrameApplied;
        private readonly SafeSignal snapshotInstalled;
        private readonly SafeSignal<InputRuling> inputReconciliationRequired;
        private readonly SafeSignal<InputRuling> inputFeedback;
        private readonly SafeSignal<InputRuling> repeatedTemporaryFeedback;

        public event Action? SnapshotRequired
        {
            add => snapshotRequired.Add(value);
            remove => snapshotRequired.Remove(value);
        }
        public event Action<uint>? PredictionReplaying
        {
            add => predictionReplaying.Add(value);
            remove => predictionReplaying.Remove(value);
        }
        public event Action? PredictionReplayed
        {
            add => predictionReplayed.Add(value);
            remove => predictionReplayed.Remove(value);
        }
        public event Action<uint>? ConfirmedFrameApplied
        {
            add => confirmedFrameApplied.Add(value);
            remove => confirmedFrameApplied.Remove(value);
        }
        public event Action<uint>? PredictedFrameApplied
        {
            add => predictedFrameApplied.Add(value);
            remove => predictedFrameApplied.Remove(value);
        }
        public event Action? SnapshotInstalled
        {
            add => snapshotInstalled.Add(value);
            remove => snapshotInstalled.Remove(value);
        }

        // The host must query the original identity or obtain an authoritative baseline. Neither
        // reason is a failure ruling. Queue recovery work outside the current driver callback.
        public event Action<InputRuling>? InputReconciliationRequired
        {
            add => inputReconciliationRequired.Add(value);
            remove => inputReconciliationRequired.Remove(value);
        }

        // Includes unpredicted query results. Terminal notifications are deduplicated within
        // the recent identity window. Queue any follow-up work outside the callback.
        public event Action<InputRuling>? InputFeedback
        {
            add => inputFeedback.Add(value);
            remove => inputFeedback.Remove(value);
        }
        internal event Action<InputRuling>? RepeatedTemporaryFeedback
        {
            add => repeatedTemporaryFeedback.Add(value);
            remove => repeatedTemporaryFeedback.Remove(value);
        }

        private bool AlreadyReported(InputRuling previous, InputRuling ruling)
        {
            if (!SameRuling(previous, ruling)) return false;
            // UI 对同一结果只提示一次，重试器仍需知道这次重投也被临时拒绝。
            if (ruling.Disposition is InputDisposition.Capacity or InputDisposition.FrameCapacity
                or InputDisposition.ActorRateLimited or InputDisposition.AheadOfWindow)
                repeatedTemporaryFeedback.Invoke(ruling);
            return true;
        }

        public LockstepClientDriver(TRule authoritativeRule, TRule? predictionRule, double fixedStepSeconds,
            int receiveWindow, int maxPredictSteps, int maxStepsPerUpdate, Func<uint, bool>? sendRepair = null,
            int maxCommandsPerFrame = 8)
            : this(authoritativeRule, predictionRule, fixedStepSeconds, receiveWindow, maxPredictSteps,
                maxStepsPerUpdate, sendRepair, sendRepairRange: null, maxCommandsPerFrame)
        {
        }

        public LockstepClientDriver(TRule authoritativeRule, TRule? predictionRule, double fixedStepSeconds,
            int receiveWindow, int maxPredictSteps, int maxStepsPerUpdate, Func<uint, uint, bool>? sendRepairRange,
            int maxCommandsPerFrame = 8)
            : this(authoritativeRule, predictionRule, fixedStepSeconds, receiveWindow, maxPredictSteps,
                maxStepsPerUpdate, sendRepair: null, sendRepairRange, maxCommandsPerFrame)
        {
        }

        private LockstepClientDriver(TRule authoritativeRule, TRule? predictionRule, double fixedStepSeconds,
            int receiveWindow, int maxPredictSteps, int maxStepsPerUpdate, Func<uint, bool>? sendRepair,
            Func<uint, uint, bool>? sendRepairRange, int maxCommandsPerFrame)
        {
            if (!(fixedStepSeconds > 0) || double.IsInfinity(fixedStepSeconds) ||
                receiveWindow < 5 || maxPredictSteps < 1 || maxStepsPerUpdate < 1 || maxCommandsPerFrame < 1)
                throw new ArgumentOutOfRangeException(nameof(receiveWindow));
            if (authoritativeRule == null)
                throw new ArgumentNullException(nameof(authoritativeRule));
            if (predictionRule != null && (ReferenceEquals(authoritativeRule, predictionRule) ||
                authoritativeRule.SnapshotSize != predictionRule.SnapshotSize))
                throw new ArgumentException("Prediction needs a separate rule with the same snapshot format.", nameof(predictionRule));

            // 在构造时共享两个委托，分发事件和退出推进作用域都不分配内存。
            Func<bool> canContinue = () => !cancelled;
            Action<Exception> report = error => CallbackError?.Invoke(error);
            snapshotRequired = new SafeSignal { Error = report, CanContinue = canContinue };
            predictionReplaying = new SafeSignal<uint> { Error = report, CanContinue = canContinue };
            predictionReplayed = new SafeSignal { Error = report, CanContinue = canContinue };
            confirmedFrameApplied = new SafeSignal<uint> { Error = report, CanContinue = canContinue };
            predictedFrameApplied = new SafeSignal<uint> { Error = report, CanContinue = canContinue };
            snapshotInstalled = new SafeSignal { Error = report, CanContinue = canContinue };
            inputReconciliationRequired = new SafeSignal<InputRuling> { Error = report, CanContinue = canContinue };
            inputFeedback = new SafeSignal<InputRuling> { Error = report, CanContinue = canContinue };
            repeatedTemporaryFeedback = new SafeSignal<InputRuling> { Error = report, CanContinue = canContinue };

            fixedStep = fixedStepSeconds;
            playbackWindow = receiveWindow - 1;
            SnapshotSize = authoritativeRule.SnapshotSize;
            authority = new ConfirmedFrameDriver<TRule>(authoritativeRule, 1, receiveWindow, maxCommandsPerFrame);
            prediction = predictionRule;
            buffer = new JitterBufferController(playbackWindow);
            predictLimit = maxPredictSteps;
            stepBudget = maxStepsPerUpdate;
            maxCommands = maxCommandsPerFrame;
            this.sendRepair = sendRepair;
            this.sendRepairRange = sendRepairRange;
            localInputs = new LocalInput[checked(maxPredictSteps * maxCommandsPerFrame)];
            predictionCommands = new OrderedCommand[maxCommandsPerFrame];
            settledInputs = new InputRuling[Math.Max(64, localInputs.Length)];
            if (prediction != null)
                authority.CopyLatestStateTo(prediction);
        }

        // 房间线程接收权威帧后先入队。包到达只说明这些命令已知，执行时机由 Update 统一控制。
        public bool ReceiveFrame(uint step, ReadOnlySpan<OrderedCommand> commands)
        {
            if (commands.Length > maxCommands || step <= ConfirmedStep)
                return false;
            if (step - ConfirmedStep > (uint)playbackWindow)
                receiveWindowExceeded = true;
            return authority.Receive(step, commands);
        }

        // Seal timestamps use server monotonic time. ClockSyncFilter maps them to client time.
        /// <summary>记录服务器最新封定位置及时间，让缺失的末帧也能被发现。进度消息不包含该帧命令。</summary>
        public void ObserveProgress(uint latestSealed, double serverSealTime)
        {
            if (latestSealed <= sealedThrough || !Finite(serverSealTime))
                return;
            sealedThrough = latestSealed;
            latestSealTime = serverSealTime;
        }

        public void SetSealSchedule(uint firstStep, double firstServerSealTime)
        {
            if (firstStep == 0 || !Finite(firstServerSealTime))
                throw new ArgumentOutOfRangeException(nameof(firstStep));
            scheduleStep = firstStep;
            scheduleSealTime = firstServerSealTime;
        }

        internal uint SealedThrough => sealedThrough;

        internal void ResetRemoteClock()
        {
            Clock.Reset();
            sealedThrough = scheduleStep = 0;
            latestSealTime = scheduleSealTime = 0;
            lastRepair = double.NegativeInfinity;
        }

        public void StopSealSchedule() => scheduleStep = 0;

        public bool QueuePrediction(uint step, ReadOnlySpan<OrderedCommand> commands) =>
            QueuePrediction(step, step, commands, explicitWindow: false);

        // The original validity window survives reconnect. A new explicit ruling may move the command to
        // a different frame inside that window, but a snapshot alone never authorizes that command.
        public bool QueuePrediction(uint step, uint expireStep, ReadOnlySpan<OrderedCommand> commands) =>
            QueuePrediction(step, expireStep, commands, explicitWindow: true);

        private bool QueuePrediction(uint step, uint expireStep, ReadOnlySpan<OrderedCommand> commands, bool explicitWindow)
        {
            using var advance = new AdvanceScope(this);
            if (cancelled) return false;
            if (prediction == null || step <= ConfirmedStep || step - ConfirmedStep > (uint)predictLimit ||
                expireStep < step || commands.Length == 0 || commands.Length > maxCommands ||
                commands.Length > localInputs.Length - localInputCount)
                return false;
            for (int i = 0; i < localInputCount; i++)
                if (localInputs[i].PredictedAt(ConfirmedStep, predictLimit) == step)
                    return false;

            for (int i = 0; i < commands.Length; i++)
            {
                var command = commands[i];
                if (command.Actor < 0 || command.Sequence == 0 || FindInput(command.Actor, command.Sequence) >= 0 ||
                    FindSettledIndex(command.Actor, command.Sequence) >= 0)
                    return false;
                for (int j = 0; j < i; j++)
                    if (SameIdentity(commands[j], command.Actor, command.Sequence))
                        return false;
            }

            foreach (var command in commands)
                localInputs[localInputCount++] = new LocalInput(command, step, expireStep, recoveryPending, explicitWindow);
            if (!recoveryPending && step <= PredictedStep)
                ReplayPrediction(PredictedStep, step);
            return true;
        }

        // 用玩家和请求序号找到本地预测，再按权威裁定修正。重复回执要识别为同一输入，避免再播一次技能。
        /// <summary>用玩家和原序号关联裁定。服务器指定的执行步可能与预测步不同，必要时移除或重新安排预测。</summary>
        public bool ApplyInputRuling(InputRuling ruling)
        {
            using var advance = new AdvanceScope(this);
            if (cancelled) return false;
            if (!RealtimeInputWire.IsValid(ruling))
                return false;
            int index = FindInput(ruling.Actor, ruling.Sequence);
            if (index < 0)
                return ApplyRecentRuling(ruling);

            ref LocalInput input = ref localInputs[index];
            var previous = input.Ruling;
            if (ruling.Disposition is InputDisposition.Unknown or InputDisposition.HistoryUnavailable)
            {
                if (IsProvisional(previous.Disposition))
                {
                    uint affected = input.PredictedAt(ConfirmedStep, predictLimit);
                    RetireInput(index, ruling);
                    RefreshPrediction(affected);
                    inputFeedback.Invoke(ruling);
                    inputReconciliationRequired.Invoke(ruling);
                }
                return true;
            }
            if (previous.Disposition == InputDisposition.Queued &&
                ruling.Disposition is InputDisposition.Capacity or InputDisposition.FrameCapacity or InputDisposition.ActorRateLimited or InputDisposition.AheadOfWindow)
                return true;
            if (AlreadyReported(previous, ruling) ||
                (!IsProvisional(previous.Disposition) && IsProvisional(ruling.Disposition)))
                return true;
            if (!IsProvisional(previous.Disposition) &&
                !(previous.Disposition == InputDisposition.Applied && ruling.Disposition == InputDisposition.Covered &&
                    ruling.ExecutionStep >= previous.ExecutionStep))
                return false;
            if (previous.Disposition == InputDisposition.Queued && ruling.Disposition == InputDisposition.Queued)
                return false;
            if (ruling.Disposition == InputDisposition.Queued && ruling.ExecutionStep > input.ExpireStep)
                return false;

            uint before = input.PredictedAt(ConfirmedStep, predictLimit);
            input.Ruling = ruling;
            uint after = input.PredictedAt(ConfirmedStep, predictLimit);
            if (RepresentedOrFinal(ruling))
                RetireInput(index, ruling);
            if (before != after)
                RefreshPrediction(Earliest(before, after));
            if (IsProvisional(previous.Disposition))
                inputFeedback.Invoke(ruling);
            return true;
        }

        private bool ApplyRecentRuling(InputRuling ruling)
        {
            int index = FindSettledIndex(ruling.Actor, ruling.Sequence);
            if (index < 0)
            {
                RememberRuling(ruling);
                inputFeedback.Invoke(ruling);
                return true;
            }
            var previous = settledInputs[index];
            if (AlreadyReported(previous, ruling))
                return true;
            if (!IsProvisional(previous.Disposition))
                return IsProvisional(ruling.Disposition) ||
                    (ruling.Disposition == InputDisposition.Applied && previous.Disposition == InputDisposition.Covered &&
                        ruling.ExecutionStep <= previous.ExecutionStep);
            ResolveRecent(index, ruling);
            return true;
        }

        private void ResolveRecent(int index, InputRuling ruling)
        {
            settledInputs[index] = ruling;
            inputFeedback.Invoke(ruling);
        }

        // Call only with authenticated coverage for a state we have actually applied. Frame IDs from
        // sparse authority coverage must never be converted into a continuous sequence watermark.
        // 权威视图可能只覆盖部分请求。连续水位和零散覆盖区间分开处理，不能因为看到了较大的序号就提前清掉中间的输入。
        /// <summary>只传入已安装权威状态明确覆盖的序号。例如连续覆盖到 2 且额外覆盖 4，序号 3 仍需核对。</summary>
        public bool ApplyInputCoverage(uint authoritativeStep, int actor, uint coveredThrough,
            ReadOnlySpan<InputCoverageRange> ranges)
        {
            using var advance = new AdvanceScope(this);
            if (cancelled) return false;
            if (actor < 0 || authoritativeStep > ConfirmedStep ||
                (authoritativeStep == 0 && (coveredThrough != 0 || ranges.Length != 0)))
                return false;
            foreach (var range in ranges)
                if (range.First == 0 || range.Last < range.First)
                    return false;

            PendingInputs?.ConfirmCoverage(authoritativeStep, actor, coveredThrough, ranges);
            if (cancelled) return false;

            // A snapshot can retire predictions before its sparse coverage arrives.
            for (int i = 0; i < settledInputs.Length; i++)
            {
                if (cancelled) return false;
                var recent = settledInputs[i];
                if (recent.Sequence == 0 || recent.Actor != actor || !IsProvisional(recent.Disposition) ||
                    recent.ExecutionStep > authoritativeStep || !IsCovered(recent.Sequence, coveredThrough, ranges))
                    continue;
                ResolveRecent(i, new InputRuling(actor, recent.Sequence, InputDisposition.Covered, authoritativeStep));
            }

            uint firstAffected = 0;
            for (int i = localInputCount - 1; i >= 0; i--)
            {
                ref LocalInput input = ref localInputs[i];
                if (cancelled) return false;
                if (input.Command.Actor != actor || input.Ruling.ExecutionStep > authoritativeStep ||
                    !IsCovered(input.Command.Sequence, coveredThrough, ranges))
                    continue;
                firstAffected = Earliest(firstAffected, input.PredictedAt(ConfirmedStep, predictLimit));
                RetireFromAuthority(i, new InputRuling(actor, input.Command.Sequence, InputDisposition.Covered, authoritativeStep));
            }
            if (cancelled) return false;
            RefreshPrediction(firstAffected);
            return true;
        }

        // 按固定步长消耗累计时间。在连续确认帧和本次预算允许时推进确认世界，并把预测过的输入与权威命令逐步比较。
        public int Update(double now, double elapsed, double jitterP95, bool computeBudgetExceeded = false)
        {
            using var advance = new AdvanceScope(this);
            if (cancelled) return 0;
            if (!Finite(now) || !Finite(elapsed) || elapsed < 0)
                throw new ArgumentOutOfRangeException(nameof(elapsed));
            Clock.Advance(elapsed);
            buffer.UpdateTarget(jitterP95, fixedStep);
            if (recoveryPending || ConfirmedStep == uint.MaxValue)
                return 0;
            BufferMode = buffer.SelectMode(BufferedSteps, computeBudgetExceeded || receiveWindowExceeded);
            if (BufferMode == JitterBufferMode.SnapshotJump)
            {
                RequestSnapshot();
                return 0;
            }

            if (!started)
            {
                credit = Math.Min(fixedStep, credit + elapsed);
                // Near the final frame the room may never produce a full jitter buffer.
                if (BufferedSteps < Math.Min((uint)buffer.TargetSteps, uint.MaxValue - ConfirmedStep))
                {
                    RepairIfDue(now, jitterP95);
                    return 0;
                }
                started = true;
            }
            else
            {
                double scale = JitterBufferController.PlaybackScale(BufferMode);
                credit = Math.Min(fixedStep * stepBudget, credit + elapsed * scale);
            }

            // 缺下一确认帧时保留确认状态并检查补帧时机。有独立预测世界时，画面仍可在预测窗口内前进。
            if (BufferedSteps == 0)
            {
                credit = Math.Min(fixedStep, credit + elapsed);
                RepairIfDue(now, jitterP95);
                if (!cancelled) AdvancePrediction(elapsed);
                return 0;
            }

            int advanced = 0;
            uint firstMismatch = 0;
            uint predictedHead = PredictedStep;
            while (BufferedSteps > 0 && credit + Epsilon >= fixedStep && advanced < stepBudget)
            {
                uint next = ConfirmedStep + 1;
                ReadOnlySpan<OrderedCommand> applied = authority.NextCommands;
                if (firstMismatch == 0 && prediction != null && next <= predictedHead &&
                    !SameCommands(CommandsAt(next), applied))
                    firstMismatch = next;
                authority.Advance(1);
                ReconcileAppliedFrame(next, applied);
                confirmedFrameApplied.Invoke(next);
                credit = Math.Max(0, credit - fixedStep);
                advanced++;
                if (cancelled) return advanced;
            }
            if (prediction != null && advanced != 0)
            {
                predictionCredit = 0;
                if (firstMismatch != 0 || ConfirmedStep > predictedHead)
                    ReplayPrediction(Math.Max(predictedHead, ConfirmedStep), firstMismatch);
            }
            else if (prediction == null)
                PredictedStep = ConfirmedStep;
            return advanced;
        }

#if UNITY_5_3_OR_NEWER
        private static readonly Unity.Profiling.ProfilerMarker InstallMarker = new Unity.Profiling.ProfilerMarker("Horai.Snapshot.InstallState");
#endif
        internal bool RequiresVerifiedSnapshot { get; set; }
        internal bool Advancing => advanceDepth != 0;

        // 安装的是权威帧结束后的状态。恢复预测前还要检查待定输入是否已被体现、是否过期，以及服务端是否给出了执行帧。
        public void InstallSnapshot(uint step, ReadOnlySpan<byte> state, bool awaitCatchUp = false) =>
            InstallSnapshot(step, state, awaitCatchUp, null);

        internal bool InstallSnapshot(uint step, ReadOnlySpan<byte> state, bool awaitCatchUp, ulong? expectedHash,
            Action<uint, ulong>? committed = null)
        {
            if (RequiresVerifiedSnapshot && !expectedHash.HasValue)
                throw new InvalidOperationException("Use HoraiSession.InstallVerifiedSnapshot when verification is enabled.");
            using var advance = new AdvanceScope(this);
            if (cancelled) return false;
#if UNITY_5_3_OR_NEWER
            using var scope = InstallMarker.Auto();
#endif
            if (step < ConfirmedStep)
                throw new ArgumentOutOfRangeException(nameof(step));
            authority.InstallSnapshot(step, state, expectedHash);
            // Publish verification before input, prediction or snapshot observers can submit another hash.
            if (expectedHash.HasValue) committed?.Invoke(step, expectedHash.Value);
            for (int i = localInputCount - 1; i >= 0; i--)
            {
                ref LocalInput input = ref localInputs[i];
                input.RequiresRuling = true;
                ReconcileInput(i, step);
                if (cancelled) return false;
            }
            if (prediction != null)
            {
                uint replayThrough = awaitCatchUp ? step : LastAuthorizedPrediction();
                try
                {
                    ReplayPrediction(replayThrough, firstInvalid: PredictedStep > step ? 1u : 0, reset: true);
                    if (cancelled) return false;
                }
                catch (Exception error)
                {
                    // Authority already committed. A partial prediction reset cannot be retried safely.
                    throw authority.StopAfterSnapshotFailure(error);
                }
            }
            else
                PredictedStep = step;
            started = receiveWindowExceeded = false;
            recoveryPending = awaitCatchUp;
            credit = predictionCredit = 0;
            lastRepair = double.NegativeInfinity;
            snapshotInstalled.Invoke();
            return !cancelled;
        }

        public void RequestSnapshot()
        {
            if (!recoveryPending)
                RestartRecovery();
        }

        // Rebind replaces the previous transfer, even when that transfer was still pending.
        public void RestartRecovery()
        {
            using var advance = new AdvanceScope(this);
            if (cancelled) return;
            recoveryPending = true;
            BufferMode = JitterBufferMode.SnapshotJump;
            snapshotRequired.Invoke();
        }

        internal bool AdvanceRecoveryFrame(ConfirmedFrame frame) =>
            AdvanceRecoveryFrame(frame.Step, frame.Commands);

        // 恢复期间每次只接受紧接确认态的下一步。处理完先同步预测世界，再通知观察者，避免旧预测混入追帧。
        internal bool AdvanceRecoveryFrame(uint step, ReadOnlySpan<OrderedCommand> commands)
        {
            using var advance = new AdvanceScope(this);
            if (cancelled) return false;
            if (!recoveryPending || step != (ulong)ConfirmedStep + 1 || !authority.Receive(step, commands))
                return false;

            authority.Advance(1);
            ReconcileAppliedFrame(step, commands);
            if (cancelled) return false;
            if (prediction != null)
                authority.CopyLatestStateTo(prediction);
            PredictedStep = ConfirmedStep;
            confirmedFrameApplied.Invoke(ConfirmedStep);
            return !cancelled;
        }

        internal bool CompleteRecovery()
        {
            using var advance = new AdvanceScope(this);
            if (cancelled) return false;
            if (!recoveryPending)
                return false;
            recoveryPending = false;
            started = true;
            if (prediction != null)
            {
                uint through = LastAuthorizedPrediction();
                if (through > ConfirmedStep)
                    ReplayPrediction(through, firstInvalid: 0, reset: false);
            }
            return !cancelled;
        }

        // 只有已知进度能证明缺口且超过在途宽限时才请求补发。刚发出的包可能仍在路上。
        private void RepairIfDue(double now, double margin)
        {
            ulong tail = (ulong)ConfirmedStep + (uint)BufferedSteps;
            if ((sendRepair == null && sendRepairRange == null) || tail == uint.MaxValue ||
                now - lastRepair + Epsilon < RepairInterval)
                return;
            uint next = (uint)tail + 1;
            bool laterFrameReceived = authority.HighestReceivedStep > next;
            double serverSeal = next <= sealedThrough
                ? latestSealTime - (sealedThrough - next) * fixedStep
                : scheduleStep != 0 && next >= scheduleStep
                    ? scheduleSealTime + (next - scheduleStep) * fixedStep
                    : double.PositiveInfinity;
            double graceEndsAt = serverSeal - Clock.OffsetSeconds + Clock.RoundTripSeconds * 0.5 + margin;
            if (laterFrameReceived || now >= graceEndsAt)
            {
                // Failed sends also back off so a disconnected adapter is not polled every render frame.
                lastRepair = now;
                if (sendRepairRange != null)
                {
                    uint end = authority.EndOfMissingGap(next, RealtimeFrameWire.MaxRepairBatchSteps, sealedThrough);
                    sendRepairRange(next, end);
                }
                else
                    sendRepair!(next);
            }
        }

        private void AdvancePrediction(double elapsed)
        {
            if (prediction == null)
                return;
            predictionCredit = Math.Min(stepBudget * fixedStep, predictionCredit + elapsed);
            int steps = 0;
            while (PredictedStep < uint.MaxValue && PredictedStep - ConfirmedStep < (uint)predictLimit &&
                   predictionCredit + Epsilon >= fixedStep && steps < stepBudget)
            {
                uint next = PredictedStep + 1;
                prediction.Step(next, CommandsAt(next));
                PredictedStep = next;
                predictedFrameApplied.Invoke(next);
                if (cancelled) return;
                steps++;
                predictionCredit = Math.Max(0, predictionCredit - fixedStep);
            }
        }

        // 从确认状态重建预测世界，重新应用各帧有效输入；重演边界通知表现层处理先前已播放的事件。
        // 先回到可信的确认态，再重放仍然有效的预测。表现层可在重演前后比对事件键，撤销没有再次出现的效果。
        private void ReplayPrediction(uint through, uint firstInvalid, bool reset = false)
        {
            if (reset || firstInvalid != 0)
                predictionReplaying.Invoke(reset ? 0u : firstInvalid);
            if (cancelled) return;
            var replayRule = prediction ?? throw new InvalidOperationException("Prediction is disabled.");
            authority.CopyLatestStateTo(replayRule);
            PredictedStep = ConfirmedStep;
            while (PredictedStep < through)
            {
                uint next = PredictedStep + 1;
                replayRule.Step(next, CommandsAt(next));
                PredictedStep = next;
                predictedFrameApplied.Invoke(next);
                if (cancelled) return;
            }
            if (firstInvalid != 0)
                RollbackCount++;
            if (reset || firstInvalid != 0)
                predictionReplayed.Invoke();
        }

        private ReadOnlySpan<OrderedCommand> CommandsAt(uint step)
        {
            int count = 0;
            for (int i = 0; i < localInputCount && count < predictionCommands.Length; i++)
                if (localInputs[i].PredictedAt(ConfirmedStep, predictLimit) == step)
                    predictionCommands[count++] = localInputs[i].Command;
            return predictionCommands.AsSpan(0, count);
        }

        internal PendingInputManager? PendingInputs { get; set; }

        // 以确认帧中的实际命令为准。即使排队回执缺失，也要核对原输入，避免已执行的动作在预测中再出现一次。
        private void ReconcileAppliedFrame(uint step, ReadOnlySpan<OrderedCommand> commands)
        {
            foreach (var command in commands)
            {
                if (cancelled) return;
                // 即使未预测且回执全丢，确认帧也能为原请求收尾。先核对载荷，再派发按身份匹配的通知。
                PendingInputs?.ConfirmCommand(command, step);
                if (cancelled) return;
                int index = FindInput(command.Actor, command.Sequence);
                if (index >= 0)
                {
                    var predicted = localInputs[index].Command;
                    var result = predicted.Action == command.Action && predicted.Argument == command.Argument
                        ? new InputRuling(command.Actor, command.Sequence, InputDisposition.Applied, step)
                        : new InputRuling(command.Actor, command.Sequence, InputDisposition.SequenceConflict);
                    RetireFromAuthority(index, result);
                }
                else
                {
                    int recent = FindSettledIndex(command.Actor, command.Sequence);
                    if (recent >= 0 && IsProvisional(settledInputs[recent].Disposition))
                        ResolveRecent(recent, new InputRuling(command.Actor, command.Sequence, InputDisposition.Applied, step));
                }
            }

            for (int i = localInputCount - 1; i >= 0 && !cancelled; i--)
                ReconcileInput(i, step);
        }

        private void ReconcileInput(int index, uint step)
        {
            ref LocalInput input = ref localInputs[index];
            if (RepresentedOrFinal(input.Ruling))
            {
                RetireInput(index, input.Ruling);
                return;
            }
            if (!IsProvisional(input.Ruling.Disposition))
                return;

            // An assigned frame can still arrive until authority reaches it. Without a reply,
            // retain the command for at most one prediction window after its local frame.
            uint assigned = input.Ruling.ExecutionStep;
            if (step < input.ExpireStep && (assigned != 0
                    ? step < assigned
                    : (ulong)step < (ulong)input.LocalStep + (uint)predictLimit - 1))
                return;

            bool notify = input.ExplicitWindow;
            var command = input.Command;
            var unresolved = new InputRuling(command.Actor, command.Sequence, InputDisposition.NeedsQuery);
            RetireInput(index, unresolved);
            inputFeedback.Invoke(unresolved);
            if (notify)
                inputReconciliationRequired.Invoke(new InputRuling(command.Actor, command.Sequence, InputDisposition.Unknown));
        }

        private uint LastAuthorizedPrediction()
        {
            uint through = ConfirmedStep;
            for (int i = 0; i < localInputCount; i++)
                through = Math.Max(through, localInputs[i].PredictedAt(ConfirmedStep, predictLimit));
            return through;
        }

        private bool RepresentedOrFinal(InputRuling ruling) =>
            ruling.Disposition is InputDisposition.Rejected or InputDisposition.Expired or InputDisposition.MatchCapacityExhausted or InputDisposition.SequenceConflict ||
            ((ruling.Disposition is InputDisposition.Applied or InputDisposition.Covered) &&
                ruling.ExecutionStep <= ConfirmedStep);

        private void RefreshPrediction(uint firstAffected)
        {
            if (prediction != null && !recoveryPending && firstAffected > ConfirmedStep && firstAffected <= PredictedStep)
                ReplayPrediction(PredictedStep, firstAffected);
        }

        private int FindInput(int actor, uint sequence)
        {
            for (int i = 0; i < localInputCount; i++)
                if (SameIdentity(localInputs[i].Command, actor, sequence))
                    return i;
            return -1;
        }

        private int FindSettledIndex(int actor, uint sequence)
        {
            for (int i = 0; i < settledInputs.Length; i++)
                if (settledInputs[i].Actor == actor && settledInputs[i].Sequence == sequence)
                    return i;
            return -1;
        }

        private void RetireFromAuthority(int index, InputRuling ruling)
        {
            bool notify = IsProvisional(localInputs[index].Ruling.Disposition);
            RetireInput(index, ruling);
            if (notify)
                inputFeedback.Invoke(ruling);
        }

        private void RetireInput(int index, InputRuling ruling)
        {
            RememberRuling(ruling);
            RemoveInput(index);
        }

        // 保留近期裁定以识别重复和迟到回执。有限历史不能当作永久业务账本。
        private void RememberRuling(InputRuling ruling)
        {
            settledInputs[settledCursor] = ruling;
            settledCursor = (settledCursor + 1) % settledInputs.Length;
        }

        private void RemoveInput(int index)
        {
            int trailing = --localInputCount - index;
            if (trailing > 0)
                Array.Copy(localInputs, index + 1, localInputs, index, trailing);
            localInputs[localInputCount] = default;
        }

        private static bool IsCovered(uint sequence, uint coveredThrough, ReadOnlySpan<InputCoverageRange> ranges)
        {
            if (sequence <= coveredThrough)
                return true;
            foreach (var range in ranges)
                if (range.First <= sequence && sequence <= range.Last)
                    return true;
            return false;
        }

        private static uint Earliest(uint left, uint right) =>
            left == 0 ? right : right == 0 ? left : Math.Min(left, right);

        private static bool IsProvisional(InputDisposition disposition) =>
            disposition is InputDisposition.Unknown or InputDisposition.Queued or InputDisposition.HistoryUnavailable
                or InputDisposition.NeedsQuery or InputDisposition.Capacity or InputDisposition.FrameCapacity or InputDisposition.ActorRateLimited or InputDisposition.AheadOfWindow;

        private static bool SameRuling(InputRuling left, InputRuling right) =>
            left.Disposition == right.Disposition && left.ExecutionStep == right.ExecutionStep && left.RetryFromStep == right.RetryFromStep;

        private static bool SameIdentity(OrderedCommand command, int actor, uint sequence) =>
            command.Actor == actor && command.Sequence == sequence;

        private static bool SameCommands(ReadOnlySpan<OrderedCommand> left, ReadOnlySpan<OrderedCommand> right) =>
            MemoryMarshal.AsBytes(left).SequenceEqual(MemoryMarshal.AsBytes(right));

        private static bool Finite(double number) => !double.IsInfinity(number) && !double.IsNaN(number);

        private struct LocalInput
        {
            public readonly OrderedCommand Command;
            public readonly uint LocalStep, ExpireStep;
            public readonly bool ExplicitWindow;
            public InputRuling Ruling;
            public bool RequiresRuling;

            public LocalInput(OrderedCommand command, uint localStep, uint expireStep, bool requiresRuling, bool explicitWindow)
            {
                Command = command;
                LocalStep = localStep;
                ExpireStep = expireStep;
                Ruling = default;
                RequiresRuling = requiresRuling;
                ExplicitWindow = explicitWindow;
            }

            public uint PredictedAt(uint confirmed, int predictLimit)
            {
                uint step = Ruling.Disposition switch
                {
                    InputDisposition.Queued => Ruling.ExecutionStep,
                    InputDisposition.Unknown when !RequiresRuling => LocalStep,
                    _ => 0
                };
                return step > confirmed && step <= ExpireStep && step - confirmed <= (uint)predictLimit ? step : 0;
            }
        }
    }

    public readonly struct InputCoverageRange
    {
        public readonly uint First, Last;

        public InputCoverageRange(uint first, uint last)
        {
            First = first;
            Last = last;
        }
    }
}
