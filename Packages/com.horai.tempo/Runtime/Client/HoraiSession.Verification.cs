#nullable enable
using System;

namespace Horai
{
    public enum SessionError
    {
        None, StaleConnection, InvalidPacket, SnapshotRejected, SnapshotRollbackFailed,
        StateMismatch, ConflictingHash, HistoryUnavailable, Timeout, RetryExhausted,
        SimulationFailed, CallbackFailed, SendFailed, IncompatibleVersion, GenerationExhausted,
        TicketExpired, OwnerChanged, SnapshotGone, ServerBusy, MatchEnded, InputUncertain
    }

    public enum RecoveryAction { None, Reconnect, RefreshTicket, Reroute, RefreshSnapshot, Query, FinalResult, Stop }

    // 网络适配器把具体 HTTP 状态或控制消息翻译为业务原因。未确认请求始终保留原身份。
    public static class RecoveryPolicy
    {
        public static RecoveryAction For(SessionError error) => error switch
        {
            SessionError.None or SessionError.StaleConnection or SessionError.InvalidPacket => RecoveryAction.None,
            SessionError.TicketExpired => RecoveryAction.RefreshTicket,
            SessionError.OwnerChanged => RecoveryAction.Reroute,
            SessionError.ServerBusy or SessionError.SendFailed or SessionError.Timeout => RecoveryAction.Reconnect,
            SessionError.SnapshotGone or SessionError.SnapshotRejected or SessionError.HistoryUnavailable
                or SessionError.StateMismatch => RecoveryAction.RefreshSnapshot,
            SessionError.MatchEnded => RecoveryAction.FinalResult,
            SessionError.InputUncertain => RecoveryAction.Query,
            _ => RecoveryAction.Stop
        };
    }

    /// <summary>单局累计计数和当前采样。由会话拥有线程读取，不参与规则状态或校验。</summary>
    public sealed partial class HoraiMetrics
    {
        public long Mismatches { get; internal set; }
        public long Matches { get; internal set; }
        // 仅统计确认帧的定期采样；快照可更新最近验证步，但不计入样本。
        public long ExpectedSamples { get; internal set; }
        public long CompletedSamples { get; internal set; }
        public long MissedSamples { get; internal set; }
        public long EvictedSamples { get; internal set; }
        public uint LastVerifiedStep { get; internal set; }
        public uint UnverifiedSteps { get; internal set; }
        public long Recoveries { get; internal set; }
        public long Reconnects { get; internal set; }
        public long Repairs { get; internal set; }
        public long RejectedPackets { get; internal set; }
        public long CallbackErrors { get; internal set; }
        public double RecoverySeconds { get; internal set; }
        public double RttSeconds { get; internal set; }
        public double JitterP95Seconds { get; internal set; }
        public uint ConfirmedStep { get; internal set; }
        public uint PredictedStep { get; internal set; }
        public int BufferedSteps { get; internal set; }
        public int Rollbacks { get; internal set; }
    }

    /// <summary>一次对局的认证身份。可见范围应包含角色和权限版本，观战者的 Actor 为 -1。</summary>
    public sealed class SessionIdentity
    {
        public string Match { get; }
        public string Principal { get; }
        public string Visibility { get; }
        public int Actor { get; }

        public SessionIdentity(string match, string principal, string visibility, int actor)
        {
            if (string.IsNullOrWhiteSpace(match) || string.IsNullOrWhiteSpace(principal) ||
                string.IsNullOrWhiteSpace(visibility) || actor < -1) throw new ArgumentException("Invalid session identity");
            Match = match;
            Principal = principal;
            Visibility = visibility;
            Actor = actor;
        }

        public bool Matches(SessionIdentity other) => other != null && Match == other.Match &&
            Principal == other.Principal && Visibility == other.Visibility && Actor == other.Actor;
    }

    public sealed partial class HoraiSession<TRule>
    {
        private StateVerifier? verifier;
        private uint? divergent;
        private int mismatchLimit, consecutive;
        private ulong? expectedSnapshot;
        private const int SampleWindow = 64;
        private uint sampleInterval, sampleBase, lastMatch;
        private int stable, missed;
        private bool coverageLost;
        private double recoveryStarted;
        public HoraiMetrics Metrics { get; } = new HoraiMetrics();
        public SessionError LastError { get; private set; }
        public Exception? LastException { get; private set; }
        private readonly SafeSignal<uint> stateMismatch = new SafeSignal<uint>();
        public event Action<uint>? StateMismatch
        {
            add => stateMismatch.Add(value);
            remove => stateMismatch.Remove(value);
        }

        private int missingMetadata;
        public RecoveryAction ReportSnapshotGone(long owner, long request)
        {
            if (owner != ConnectionToken || request != SnapshotToken ||
                Phase is not (SessionPhase.Downloading or SessionPhase.AwaitingSnapshot)) return RecoveryAction.None;
            if (Phase == SessionPhase.Downloading) return HandleFailure(owner, SessionError.SnapshotGone);
            LastError = SessionError.SnapshotGone;
            if (++missingMetadata < retries && now < deadline)
            {
                Request();
                return RecoveryAction.RefreshSnapshot;
            }
            Disconnected(owner);
            return Phase == SessionPhase.Failed ? RecoveryAction.Stop : RecoveryAction.Reconnect;
        }

        public RecoveryAction ReportFailure(long owner, SessionError reason) =>
            reason == SessionError.SnapshotGone ? RecoveryAction.None : HandleFailure(owner,reason);

        private RecoveryAction HandleFailure(long owner, SessionError reason)
        {
            if (owner != ConnectionToken || Phase is SessionPhase.Closed or SessionPhase.Failed or SessionPhase.Backoff)
                return RecoveryAction.None;
            var action = RecoveryPolicy.For(reason);
            if (action == RecoveryAction.None) return action;
            LastError = reason;
            switch (action)
            {
                case RecoveryAction.Stop:
                case RecoveryAction.FinalResult:
                    Fail(reason);
                    break;
                case RecoveryAction.RefreshSnapshot:
                    if (Phase == SessionPhase.Online) Driver.RequestSnapshot();
                    else if (Phase is SessionPhase.Downloading or SessionPhase.CatchingUp or SessionPhase.AwaitingSnapshot)
                    {
                        connection.AttachRecovery(null);
                        if (recovery!.FailTransfer(now)) Request();
                        else Disconnected(owner);
                    }
                    break;
                case RecoveryAction.RefreshTicket:
                case RecoveryAction.Reroute:
                case RecoveryAction.Reconnect:
                    Disconnected(owner);
                    break;
            }
            if (Phase == SessionPhase.Backoff && action == RecoveryAction.RefreshSnapshot) return RecoveryAction.Reconnect;
            if (Phase == SessionPhase.Failed && action != RecoveryAction.FinalResult) return RecoveryAction.Stop;
            return action;
        }

        // 只比较同一对局、同一可见范围的确认态。服务端在相同步号取 StateHash。
        public void EnableVerification(int interval, int maxMismatches = 2)
        {
            if (maxMismatches < 1) throw new ArgumentOutOfRangeException(nameof(maxMismatches));
            if (Phase != SessionPhase.Online || verifier != null) throw new InvalidOperationException();
            // 保留确认帧及其未来窗口，并为下载候选前后各留一个窗口。
            verifier = new StateVerifier(interval, SampleWindow * 3 + 1);
            sampleInterval = (uint)interval;
            sampleBase = Driver.ConfirmedStep;
            mismatchLimit = maxMismatches;
            Driver.RequiresVerifiedSnapshot = true;
            Driver.ConfirmedFrameApplied += Sample;
            Driver.SnapshotInstalled += OnSnapshotInstalled;
        }

        public SessionIdentity? Identity { get; private set; }
        private long identityCheckedFor = -1;

        // 初次鉴权后立即固定身份。跨局、换人或改变可见数据必须创建新世界和新会话。
        public void BindIdentity(SessionIdentity identity)
        {
            if (identity == null) throw new ArgumentNullException(nameof(identity));
            if (Identity != null || Phase != SessionPhase.Online || ConnectionToken != 0 ||
                Driver.ConfirmedStep != 0 || Driver.PredictedStep != 0 || inputs != null ||
                inputActor >= 0 || inputWatermark != 0) throw new InvalidOperationException("Bind before starting play");
            Identity = identity;
        }

        // 只能传入由宿主完成认证后得到的身份；不信任客户端自报的角色。
        public bool ValidateReconnectIdentity(long owner, SessionIdentity authenticated)
        {
            if (Identity == null || Phase != SessionPhase.Connecting || owner != ConnectionToken) return false;
            if (!Identity.Matches(authenticated))
            {
                Dispose();
                return false;
            }
            identityCheckedFor = owner;
            return true;
        }

        // 兼容旧 API。仅重置校验来源，不切换身份或对局。
        public bool SwitchAuthorityDomain(long owner) => ResetVerificationSource(owner);

        /// <summary>只有权威校验来源真的改变时才调用。普通换代必须保留既有证据。</summary>
        public bool ResetVerificationSource(long owner)
        {
            if (Phase != SessionPhase.Connecting || owner != ConnectionToken || verifier == null) return false;
            if (Identity != null && identityCheckedFor != owner) return false;
            verifier.Reset();
            ResetSamples();
            consecutive = 0;
            divergent = null;
            Metrics.LastVerifiedStep = 0;
            Metrics.UnverifiedSteps = Driver.ConfirmedStep;
            return true;
        }

        /// <summary>在线直接安装当前连接的权威快照。即使步号相同，也校验规则规范化后的状态。</summary>
        public bool InstallVerifiedSnapshot(long owner, uint step, ReadOnlySpan<byte> state, ulong expectedStateHash)
        {
            if (owner != ConnectionToken || Phase != SessionPhase.Online || verifier == null ||
                Driver.Advancing || step < Driver.ConfirmedStep || state.Length != Driver.SnapshotSize) return false;
            if (verifier.TryExpected(step, out ulong known) && known != expectedStateHash)
            {
                Compare(step, VerificationResult.Conflict, true);
                CorrectIfNeeded();
                return false;
            }
            try
            {
                return Driver.InstallSnapshot(step, state, false, expectedStateHash, CommitVerifiedSnapshot);
            }
            catch (SnapshotRollbackException ex)
            {
                Fail(SessionError.SnapshotRollbackFailed, ex);
            }
            catch (SnapshotRejectedException ex) when (ex.InnerException is SnapshotHashMismatchException)
            {
                Compare(step, VerificationResult.Mismatch, true);
                CorrectIfNeeded();
            }
            catch (SnapshotRejectedException ex)
            {
                LastError = SessionError.SnapshotRejected;
                LastException = ex;
            }
            return false;
        }

        private void CommitVerifiedSnapshot(uint step, ulong hash)
        {
            ResetSamples();
            SetSnapshotBase();
            Compare(step, verifier!.Remote(step, hash), true);
            Compare(step, verifier.Local(step, hash), true);
        }

        private void OnSnapshotInstalled()
        {
            // 在线安装已在驱动发布回调前结清样本。下载恢复在请求时重置。
            if (Phase == SessionPhase.Downloading) SetSnapshotBase();
        }

        // 安装快照会改变后续状态的计算起点。旧时间线上的本地结果不能继续参与比对。
        private void SetSnapshotBase()
        {
            sampleBase = Driver.ConfirmedStep;
            // 新基准已确定，清除失败候选留下的窗外值，腾出正常追帧的采样空间。
            verifier!.RetainExpected(sampleBase, sampleBase + (ulong)SampleWindow * sampleInterval);
        }

        private void ResetSamples()
        {
            // 只结清实际产生的样本，保留跨恢复累计的失配次数。
            Metrics.MissedSamples = Metrics.ExpectedSamples - Metrics.CompletedSamples;
            // 重试可以更换快照，但同域同帧的权威哈希不能变化。
            verifier?.RetainExpected(Driver.ConfirmedStep, uint.MaxValue);
            stable = missed = 0;
            lastMatch = 0;
            coverageLost = false;
        }

        // 只采集约定步号的确认态。预测世界可能暂时领先，不能作为判定失同步的证据。
        private void Sample(uint step)
        {
            if (!verifier!.ShouldSample(step)) return;
            Metrics.ExpectedSamples++;
            ulong horizon = (ulong)SampleWindow * sampleInterval;
            if (step > sampleBase + horizon)
            {
                uint expired = step - (uint)horizon;
                if (verifier.TryExpected(expired, out _)) missed = 0;
                else
                {
                    Metrics.EvictedSamples++;
                    Metrics.MissedSamples++;
                    if (++missed >= 3) coverageLost = true;
                }
            }
            Compare(step, verifier.Local(step, Driver.CapturedStateHash()));
        }

        /// <summary>接收认证通道传来的帧末哈希。远端哈希可能先于本地确认帧到达，按帧配对后才能判断是否一致。</summary>
        public bool ObserveHash(long owner, uint step, ulong hash)
        {
            if (owner != ConnectionToken || verifier == null || !verifier.ShouldSample(step) ||
                (Phase != SessionPhase.Online && Phase != SessionPhase.Downloading &&
                 Phase != SessionPhase.CatchingUp && Phase != SessionPhase.AwaitingSnapshot && Phase != SessionPhase.WaitingForRecovery)) return false;
            uint anchor = Phase == SessionPhase.Downloading ? candidateStep : Driver.ConfirmedStep;
            ulong horizon = (ulong)SampleWindow * sampleInterval;
            if (step > anchor + horizon || step + horizon <= anchor ||
                (step < sampleBase && Phase != SessionPhase.AwaitingSnapshot))
            {
                Metrics.RejectedPackets++;
                LastError = SessionError.HistoryUnavailable;
                return false;
            }
            var result = Phase is SessionPhase.WaitingForRecovery or SessionPhase.AwaitingSnapshot or SessionPhase.Downloading
                ? verifier.RemoteDuringRecovery(step, hash)
                : verifier.Remote(step, hash);
            if (result == VerificationResult.HistoryUnavailable)
            {
                LastError = SessionError.HistoryUnavailable;
                return false;
            }
            Compare(step, result);
            CorrectIfNeeded();
            return Phase != SessionPhase.Failed;
        }

        private void Compare(uint step, VerificationResult result, bool snapshot = false)
        {
            if (!snapshot && (result == VerificationResult.Match || result == VerificationResult.Mismatch))
                Metrics.CompletedSamples++;
            if (result == VerificationResult.Match)
            {
                Metrics.Matches++;
                Metrics.LastVerifiedStep = Math.Max(step, Metrics.LastVerifiedStep);
                Metrics.UnverifiedSteps = Driver.ConfirmedStep - Metrics.LastVerifiedStep;
                // 快照本身及重复包均不能恢复分歧预算。迟到的旧样本不推进连续计数。
                if (!snapshot && !divergent.HasValue && step > lastMatch)
                {
                    stable = (ulong)lastMatch + sampleInterval == step ? stable + 1 : 1;
                    lastMatch = step;
                    if (stable >= 3) consecutive = 0;
                }
            }
            if (result == VerificationResult.Conflict || result == VerificationResult.Mismatch)
            {
                LastError = result == VerificationResult.Conflict ? SessionError.ConflictingHash : SessionError.StateMismatch;
                divergent ??= step;
            }
        }

        // 确认帧回调可能发生在一批追帧中。退出驱动后才更换恢复器。
        // 先报告分歧，再按连续异常次数和证据是否冲突决定重新取快照或停止，避免无限修正。
        private bool CorrectIfNeeded()
        {
            if (divergent.HasValue)
            {
                uint step = divergent.Value;
                divergent = null;
                Metrics.Mismatches++;
                var reason = LastError;
                stateMismatch.Invoke(step);
                if (Phase is SessionPhase.Closed or SessionPhase.Failed or SessionPhase.Backoff) return true;
                if (++consecutive >= mismatchLimit || reason == SessionError.ConflictingHash)
                {
                    Fail(reason);
                    return true;
                }
            }
            else if (coverageLost) LastError = SessionError.HistoryUnavailable;
            else return false;

            if (Phase == SessionPhase.Online)
                Driver.RequestSnapshot();
            else if (Phase == SessionPhase.CatchingUp || Phase == SessionPhase.Downloading)
            {
                connection.AttachRecovery(null);
                if (recovery!.FailTransfer(now)) Request();
                else Disconnected(ConnectionToken);
            }
            return true;
        }

        private void CallbackError(Exception ex)
        {
            LastException = ex;
            Metrics.CallbackErrors++;
        }

        private void Release(long owner)
        {
            disconnectRequested.Invoke(owner);
        }

        internal void PredictionFailed(Exception cause) => Fail(SessionError.SimulationFailed, cause);

        private void Fail(SessionError error, Exception? cause = null)
        {
            if (Phase == SessionPhase.Failed || Phase == SessionPhase.Closed) return;
            LastError = error;
            if (cause != null) LastException = cause;
            Detach();
            Change(SessionPhase.Failed);
            Release(ConnectionToken);
        }

        private void SampleMetrics()
        {
            if (verifier != null) Metrics.UnverifiedSteps = Driver.ConfirmedStep - Metrics.LastVerifiedStep;
            Metrics.Repairs = connection.RepairRequests;
            Metrics.RttSeconds = Driver.Clock.RoundTripSeconds;
            Metrics.JitterP95Seconds = connection.JitterP95Seconds;
            Metrics.ConfirmedStep = Driver.ConfirmedStep;
            Metrics.PredictedStep = Driver.PredictedStep;
            Metrics.BufferedSteps = Driver.BufferedSteps;
            Metrics.Rollbacks = Driver.RollbackCount;
        }
    }
}
