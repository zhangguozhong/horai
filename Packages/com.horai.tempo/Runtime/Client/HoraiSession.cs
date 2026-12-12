#nullable enable
using System;
using System.Diagnostics;

namespace Horai
{
    /// <summary>会话阶段。已连上网络时可能仍在下载或追帧，必须结合 Online 和业务准入条件判断能否操作。</summary>
    public enum SessionPhase { Online, Backoff, Connecting, AwaitingSnapshot, Downloading, CatchingUp, Failed, Closed, WaitingForRecovery }

    /// <summary>鉴权调用返回时的状态快照。后续可玩状态请观察 PhaseChanged。</summary>
    public readonly struct AuthenticationResult
    {
        public bool GenerationAccepted { get; }
        /// <summary>本次调用是否已取得恢复资格并生成快照请求令牌。排队期间为 false。</summary>
        public bool RecoveryStarted { get; }
        public SessionPhase Phase { get; }
        public bool Online => Phase == SessionPhase.Online;

        internal AuthenticationResult(bool accepted, bool started, SessionPhase phase)
        {
            GenerationAccepted = accepted;
            RecoveryStarted = started;
            Phase = phase;
        }
    }

    /// <summary>
    /// 接管一条已鉴权的实时连接。宿主在同一线程按单调秒调用 Update、投递网络回调。
    /// 重连和快照请求携带本地令牌，异步完成后必须原样带回，避免旧回调覆盖当前连接。
    /// </summary>
    public sealed partial class HoraiSession<TRule> : IDisposable where TRule : class, IFixedStepRule
    {
        private readonly RealtimeFrameConnection<TRule> connection;
        private readonly int window, retries, budget;
        private readonly double timeout;
        private double queueAllowance, downloadIdle, catchupIdle, lastProgress;
        private bool admitted;

        // 可选额外排队时间仅适用于首次准入。换候选、重复分块均不得续期总预算。
        public void ConfigureRecoveryTimeouts(double queueSeconds, double downloadSeconds, double catchupSeconds)
        {
            if (Phase != SessionPhase.Online) throw new InvalidOperationException();
            if (!(queueSeconds >= 0 && downloadSeconds > 0 && catchupSeconds > 0) ||
                double.IsInfinity(queueSeconds + downloadSeconds + catchupSeconds))
                throw new ArgumentOutOfRangeException();
            queueAllowance = queueSeconds;
            downloadIdle = downloadSeconds;
            catchupIdle = catchupSeconds;
        }
        private readonly bool background;
        private readonly RecoveryResourceBudget? recoveryBudget;
        private SnapshotRecoveryCoordinator? recovery;
        private double now, deadline, nextRepair;
        private uint target, requestedThrough, candidateStep, candidateTarget;
        private int attempts;
        private int lastRecoveryAttempt;
        internal int RecoveryAttempt => attempts == 0 ? lastRecoveryAttempt : attempts;
        private bool updating;
        public ushort Generation => connection.Generation;
        public bool GenerationNearLimit => Generation >= ushort.MaxValue - 64;
        private long token;
        public SessionPhase Phase { get; private set; }
        /// <summary>当前连接回调的归属令牌。创建网络回调时保存该值，不能等消息出队后才读取，否则旧连接的包可能被误认成新包。</summary>
        public long ConnectionToken { get; private set; }
        /// <summary>标识当前快照请求。同一连接内重试也可能换令牌，交付分块前要保留发起下载时的值。</summary>
        public long SnapshotToken { get; private set; }
        public LockstepClientDriver<TRule> Driver => connection.Driver;
        private readonly SafeSignal<long> connectRequested = new SafeSignal<long>();
        public event Action<long>? ConnectRequested
        {
            add => connectRequested.Add(value);
            remove => connectRequested.Remove(value);
        }
        private readonly SafeSignal<long> snapshotRequested = new SafeSignal<long>();
        public event Action<long>? SnapshotRequested
        {
            add => snapshotRequested.Add(value);
            remove => snapshotRequested.Remove(value);
        }
        private readonly SafeSignal<long> disconnectRequested = new SafeSignal<long>();
        public event Action<long>? DisconnectRequested
        {
            add => disconnectRequested.Add(value);
            remove => disconnectRequested.Remove(value);
        }
        private readonly SafeSignal<SessionPhase, double> phaseChanged = new SafeSignal<SessionPhase, double>();
        public event Action<SessionPhase, double>? PhaseChanged
        {
            add => phaseChanged.Add(value);
            remove => phaseChanged.Remove(value);
        }

        public HoraiSession(RealtimeFrameConnection<TRule> authenticated, int window = 64, int retries = 3,
            int stepsPerUpdate = 5, double timeoutSeconds = 10, bool backgroundVerification = true,
            RecoveryResourceBudget? recoveryBudget = null)
        {
            connection = authenticated ?? throw new ArgumentNullException(nameof(authenticated));
            if (window < 1 || retries < 1 || stepsPerUpdate < 1 ||
                !(timeoutSeconds > 0) || double.IsInfinity(timeoutSeconds))
                throw new ArgumentOutOfRangeException(nameof(window));
            this.window = window;
            this.retries = retries;
            budget = stepsPerUpdate;
            timeout = timeoutSeconds;
            background = backgroundVerification;
            this.recoveryBudget = recoveryBudget;
            Driver.CallbackError = CallbackError;
            connection.inputHistoryUnavailable.Error = CallbackError;
            phaseChanged.Error = stateMismatch.Error = disconnectRequested.Error = CallbackError;
            connectRequested.Error = snapshotRequested.Error = CallbackError;
            connectRequested.CanContinue = () => Phase == SessionPhase.Connecting;
            snapshotRequested.CanContinue = () => Phase == SessionPhase.AwaitingSnapshot;
            Driver.SnapshotRequired += StartRecovery;
            connection.MissingHistory += ReplaceUnavailable;
            connection.RecoveryProgress += ObserveProgress;
        }

        internal Action<HoraiTraceKind,uint,InputDisposition>? TraceEvent;
        internal uint TraceTransfer { get; private set; }

        private void Change(SessionPhase phase)
        {
            if (phase == SessionPhase.Failed) TrimRecoveryCache();
            var previous = Phase;
            Phase = phase;
            if (phase == SessionPhase.WaitingForRecovery || phase == SessionPhase.AwaitingSnapshot)
                TraceTransfer = 0;
            HoraiTraceKind? kind = phase switch
            {
                SessionPhase.WaitingForRecovery => HoraiTraceKind.RecoveryQueued,
                SessionPhase.AwaitingSnapshot => HoraiTraceKind.SnapshotRequested,
                SessionPhase.Downloading => HoraiTraceKind.Downloading,
                SessionPhase.CatchingUp => HoraiTraceKind.Installed,
                SessionPhase.Online when previous == SessionPhase.CatchingUp => HoraiTraceKind.RecoveryCompleted,
                _ => null
            };
            if (kind.HasValue) TraceEvent?.Invoke(kind.Value,0,InputDisposition.Unknown);
            if (phase == SessionPhase.Online || phase == SessionPhase.Backoff) TraceTransfer = 0;
            phaseChanged.Invoke(phase, now);
        }

        // 初始连接的本地令牌为 0。线上协议仍由服务器分配严格递增的 generation。
        /// <summary>报告指定连接断开。延迟到达的旧连接断开通知不能影响新连接。</summary>
        public void Disconnected(long owner) => Disconnected(owner, double.NaN, double.NaN);

        /// <summary>
        /// 宿主报告从已知故障信号、末次收包到本次断线通知的时长。无效样本不影响断线处理。
        /// </summary>
        public void Disconnected(long owner, double disconnectDetectionSeconds, double silenceSeconds)
        {
            if (owner != ConnectionToken || Phase == SessionPhase.Closed || Phase == SessionPhase.Failed ||
                Phase == SessionPhase.Backoff) return;
            if (Phase == SessionPhase.Online) Metrics.RecoveryTiming.Reset(now);
            Metrics.RecoveryTiming.ObserveDisconnect(disconnectDetectionSeconds, silenceSeconds);
            long started = Stopwatch.GetTimestamp();
            if (Generation == ushort.MaxValue) { Fail(SessionError.GenerationExhausted); return; }
            Detach();
            if (recoveryBudget != null) TrimRecoveryCache();
            deadline = now + Math.Min(2, 0.1 * (1 << Math.Min(5, attempts))) +
                (recoveryBudget?.NextJitter() ?? 0);
            if (attempts >= retries) LastError = SessionError.RetryExhausted;
            Change(attempts >= retries ? SessionPhase.Failed : SessionPhase.Backoff);
            Release(owner);
            Metrics.RecoveryTiming.DisconnectSeconds += (Stopwatch.GetTimestamp() - started) / (double)Stopwatch.Frequency;
        }

        internal SessionContract? RequiredContract { get; set; }

        public AuthenticationResult AuthenticatedDetailed(long owner, ushort generation, Func<ArraySegment<byte>, bool, bool> send)
        {
            long previous = SnapshotToken;
            bool accepted = Authenticated(owner, generation, send);
            return new AuthenticationResult(accepted, accepted && SnapshotToken != previous, Phase);
        }

        public AuthenticationResult AuthenticatedDetailed(long owner, ushort generation, Func<ArraySegment<byte>, bool, bool> send,
            SessionContract remote)
        {
            long previous = SnapshotToken;
            bool accepted = Authenticated(owner, generation, send, remote);
            return new AuthenticationResult(accepted, accepted && SnapshotToken != previous, Phase);
        }

        /// <summary>仅表示换代已接受。恢复可能排队、被拒绝或仍在进行。</summary>
        public bool Authenticated(long owner, ushort generation, Func<ArraySegment<byte>, bool, bool> send) =>
            RequiredContract == null && Authenticate(owner, generation, send);

        public bool Authenticated(long owner, ushort generation, Func<ArraySegment<byte>, bool, bool> send,
            SessionContract remote)
        {
            if (Phase != SessionPhase.Connecting || owner != ConnectionToken) return false;
            if (RequiredContract == null || !RequiredContract.Matches(remote))
            {
                Fail(SessionError.IncompatibleVersion);
                return false;
            }
            return Authenticate(owner, generation, send);
        }

        private bool Authenticate(long owner, ushort generation, Func<ArraySegment<byte>, bool, bool> send)
        {
            if (Phase != SessionPhase.Connecting || owner != ConnectionToken) return false;
            if (Identity != null && identityCheckedFor != owner) return false;
            return connection.RebindGeneration(generation, send);
        }

        private void StartRecovery()
        {
            if (Phase != SessionPhase.Online && Phase != SessionPhase.Connecting) return;
            admitted = false;
            deadline = now + (queueAllowance > 0 ? queueAllowance : timeout);
            missingMetadata = 0;
            if (Phase == SessionPhase.Online) Metrics.RecoveryTiming.Reset(now);
            trimAfter = double.PositiveInfinity;
            recoveryStarted = now;
            target = Driver.SealedThrough;
            if (recovery != null) recovery.RestartGroup();
            else recovery = new SnapshotRecoveryCoordinator(window, Driver.SnapshotSize, retries, timeout, connection.CommandCapacity, recoveryBudget);
            Request();
        }

        private void ObserveProgress(uint step) => target = Math.Max(target, step);

        private void ReplaceUnavailable(uint step)
        {
            // 只响应本轮已经请求且尚未安装的缺口，避免迟到的旧答复打断新下载。
            if (Phase != SessionPhase.CatchingUp || step <= Driver.ConfirmedStep || step > requestedThrough)
                return;
            connection.AttachRecovery(null);
            if (recovery!.FailTransfer(now)) Request();
            else Disconnected(ConnectionToken);
        }

        private void BudgetExceeded()
        {
            LastError = SessionError.ServerBusy;
            Disconnected(ConnectionToken);
        }

        private void Request()
        {
            if (!recovery!.TryAdmit())
            {
                if (!recovery.Waiting) BudgetExceeded();
                else if (Phase != SessionPhase.WaitingForRecovery) Change(SessionPhase.WaitingForRecovery);
                return;
            }
            if (!admitted)
            {
                admitted = true;
                if (queueAllowance > 0) deadline = now + timeout;
            }
            ResetSamples();
            divergent = null;
            SnapshotToken = checked(++token);
            long request = SnapshotToken;
            Change(SessionPhase.AwaitingSnapshot);
            if (Phase != SessionPhase.AwaitingSnapshot || SnapshotToken != request) return;
            if (snapshotRequested.Count > 0 && snapshotRequested.Dispatch(request) == 0 &&
                Phase == SessionPhase.AwaitingSnapshot && SnapshotToken == request)
                Fail(SessionError.CallbackFailed, LastException);
        }

        public bool BeginSnapshot(long request, SnapshotTransfer transfer, uint sealedThrough) =>
            verifier == null && BeginTransfer(request, transfer, sealedThrough);

        /// <summary>登记即将接收的快照。sealedThrough 是已知服务端进度，可能比快照所在的步更靠后。</summary>
        public bool BeginVerifiedSnapshot(long request, SnapshotTransfer transfer, uint sealedThrough, ulong expectedStateHash)
        {
            return verifier != null && BeginTransfer(request, transfer, sealedThrough, expectedStateHash);
        }

        private bool BeginTransfer(long request, SnapshotTransfer transfer, uint sealedThrough, ulong? expectedHash = null)
        {
            if (Phase != SessionPhase.AwaitingSnapshot || request != SnapshotToken ||
                transfer.Length != Driver.SnapshotSize || transfer.Step < Driver.ConfirmedStep ||
                sealedThrough < transfer.Step) return false;
            if (!recovery!.Begin(transfer.Id, transfer.Step, transfer.Length,
                    transfer.ChunkCount, transfer.Crc, now))
            {
                if (recovery.Saturated)
                {
                    if (recoveryBudget!.MaxWaiters > 0) Request();
                    else BudgetExceeded();
                }
                return false;
            }
            // 元数据和校验值只绑定本次候选，拒绝时不能抬高下一次恢复的目标。
            TraceTransfer = transfer.Id;
            candidateStep = transfer.Step;
            candidateTarget = sealedThrough;
            expectedSnapshot = expectedHash;
            requestedThrough = 0;
            connection.AttachRecovery(recovery);
            lastProgress = now;
            Change(SessionPhase.Downloading);
            return Phase == SessionPhase.Downloading && SnapshotToken == request;
        }

        /// <summary>按请求、传输编号和从零开始的分块索引交付数据。收齐只代表下载完成，校验和安装仍由更新循环驱动。</summary>
        public bool Chunk(long request, uint transfer, int index, ReadOnlySpan<byte> data)
        {
            if (Phase != SessionPhase.Downloading || request != SnapshotToken) return false;
            int before = recovery!.RemainingChunks;
            if (!recovery.AddChunk(transfer,index,data,now)) return false;
            if (before > recovery.RemainingChunks)
            {
                lastProgress = now;
                if (recovery.RemainingChunks == 0)
                    TraceEvent?.Invoke(HoraiTraceKind.Downloaded,0,InputDisposition.Unknown);
            }
            return true;
        }

        /// <summary>报告本次下载失败。宿主应停止旧下载，后续只处理新的快照请求。</summary>
        public void DownloadFailed(long request)
        {
            if (request != SnapshotToken) return;
            if (Phase == SessionPhase.AwaitingSnapshot) { Disconnected(ConnectionToken); return; }
            if (Phase != SessionPhase.Downloading) return;
            connection.AttachRecovery(null);
            if (recovery!.FailTransfer(now)) Request();
            else Disconnected(ConnectionToken);
        }

        /// <summary>交付一条完整的 Horai 消息。先检查连接归属，再按通道和消息类型分发，实际推进留给 Update。</summary>
        public bool Receive(long owner, ArraySegment<byte> packet, bool reliable)
        {
            if (owner != ConnectionToken)
            {
                LastError = SessionError.StaleConnection;
                Metrics.RejectedPackets++;
                return false;
            }
            try
            {
                if (ReceiveCurrent(packet, reliable)) return true;
                Metrics.RejectedPackets++;
                LastError = SessionError.InvalidPacket;
            }
            catch (Exception ex) { Fail(SessionError.SimulationFailed, ex); }
            return false;
        }

        private bool ReceiveCurrent(ArraySegment<byte> packet, bool reliable)
        {
            if (Phase is SessionPhase.AwaitingSnapshot or SessionPhase.WaitingForRecovery)
            {
                // 元数据到达前还没有缓冲区，先记住可靠进度。代次和载荷仍由连接统一校验。
                if (!reliable || !PacketHeader.TryRead(packet.AsSpan(), 1, out var header) ||
                    header.MessageType != RealtimeFrameWire.Progress) return false;
                return connection.Receive(packet, true, now);
            }
            return (Phase == SessionPhase.Online || Phase == SessionPhase.Downloading ||
                Phase == SessionPhase.CatchingUp) && connection.Receive(packet, reliable, now);
        }

        public bool ObserveClock(long owner, double sent, double receivedByServer, double sentByServer, double received) =>
            owner == ConnectionToken && (Phase == SessionPhase.Online || Phase == SessionPhase.AwaitingSnapshot || Phase == SessionPhase.WaitingForRecovery ||
                Phase == SessionPhase.Downloading || Phase == SessionPhase.CatchingUp) &&
            Driver.Clock.Add(sent, receivedByServer, sentByServer, received);

        internal void RecordObserverError(Exception error) => CallbackError(error);

        // 一条已认证连接代表一个玩家，线上 Submit 不携带 actor。避免两个入口各自分配同一序号。
        private PendingInputManager? inputs;
        private int inputActor = -1;
        private uint inputWatermark;

        internal void BindInputs(int actor, PendingInputManager manager)
        {
            if (Phase == SessionPhase.Closed || Phase == SessionPhase.Failed)
                throw new InvalidOperationException("Session has ended.");
            if (inputs != null || (inputActor >= 0 && inputActor != actor))
                throw new InvalidOperationException("This connection already has an input owner.");
            if (Identity != null && Identity.Actor != actor) throw new InvalidOperationException("Identity mismatch");
            inputActor = actor;
            manager.RestoreWatermark(inputWatermark);
            inputs = manager;
            Driver.PendingInputs = manager;
        }

        internal void UnbindInputs(PendingInputManager manager)
        {
            if (inputs != manager) return;
            inputWatermark = Math.Max(inputWatermark, manager.SequenceWatermark);
            Driver.PendingInputs = inputs = null;
        }

        public bool Submit(RealtimeInputRequest input)
        {
            if (Identity?.Actor == -1 || inputs != null || Phase != SessionPhase.Online || input.Sequence == 0 ||
                input.SubmitStep == 0 || input.ExpireStep < input.SubmitStep) return false;
            inputWatermark = Math.Max(inputWatermark, input.Sequence);
            return Send(input, 0);
        }

        internal bool SubmitManaged(RealtimeInputRequest input) => Send(input, 0);
        internal bool SupportsVerifiedQueries => ((RequiredContract?.Features ?? 0) & SessionContract.VerifiedQueries) != 0;
        internal bool QueryOriginal(RealtimeInputRequest input) =>
            SupportsVerifiedQueries && input.Sequence != 0 && Send(input, input.Sequence);
        public bool Query(uint sequence)
        {
            if (Identity?.Actor == -1) return false;
            if (SupportsVerifiedQueries && inputs != null && inputs.TryOriginal(sequence, out var original))
                return QueryOriginal(original);
            return sequence != 0 && Send(default, sequence);
        }

        private bool Send(RealtimeInputRequest input, uint query)
        {
            if (Phase != SessionPhase.Online) return false;
            try
            {
                if (query == 0 ? connection.TrySendInput(input) : input.Sequence != 0 ? connection.TryQueryInput(input) : connection.TryQueryInput(query)) return true;
                LastError = SessionError.SendFailed;
            }
            catch (Exception ex)
            {
                LastException = ex;
                LastError = SessionError.SendFailed;
                Disconnected(ConnectionToken);
            }
            return false;
        }

        /// <summary>直接使用会话时由宿主驱动。若已使用 HoraiClient，就由客户端统一调用，避免把同一段时间累计两次。</summary>
        public int Update(double seconds, double elapsed, bool overloaded = false)
        {
            if (!(seconds >= now) || double.IsInfinity(seconds) || !(elapsed >= 0) || double.IsInfinity(elapsed))
                throw new ArgumentOutOfRangeException(nameof(seconds));
            // 回调可以关闭或断线，但不能递归消耗时间或推进逻辑帧。
            if (updating) return 0;
            updating = true;
            Metrics.RecoveryTiming.Tick(Phase, seconds, seconds - now, recovery?.VerificationPending == true);
            now = seconds;
            if (now >= trimAfter) TrimRecoveryCache();
            try { return Advance(elapsed, overloaded); }
            catch (Exception ex) { Fail(SessionError.SimulationFailed, ex); return 0; }
            finally { updating = false; SampleMetrics(); }
        }

        private int Advance(double elapsed, bool overloaded)
        {
            if (Phase == SessionPhase.Online)
            {
                if (Driver.RecoveryPending) StartRecovery();
                else
                {
                    int advanced = connection.Update(now, elapsed, overloaded);
                    if (Phase == SessionPhase.Online) CorrectIfNeeded();
                    return advanced;
                }
                return 0;
            }
            if (Phase == SessionPhase.Failed || Phase == SessionPhase.Closed) return 0;
            if (Phase == SessionPhase.Backoff)
            {
                if (now < deadline) return 0;
                attempts++;
                ConnectionToken = checked(++token);
                deadline = now + timeout;
                Metrics.RecoveryTiming.BeginAttempt();
                Change(SessionPhase.Connecting);
                if (Phase != SessionPhase.Connecting) return 0;
                Metrics.Reconnects++;
                if (connectRequested.Count > 0 && connectRequested.Dispatch(ConnectionToken) == 0 &&
                    Phase == SessionPhase.Connecting)
                    Fail(SessionError.CallbackFailed, LastException);
                return 0;
            }
            if (now >= deadline ||
                (Phase == SessionPhase.Downloading && downloadIdle > 0 && recovery!.RemainingChunks > 0 && now-lastProgress >= downloadIdle) ||
                (Phase == SessionPhase.CatchingUp && catchupIdle > 0 && now-lastProgress >= catchupIdle))
            {
                recovery?.CancelWait(true);
                LastError = SessionError.Timeout;
                Disconnected(ConnectionToken);
                return 0;
            }
            if (Phase == SessionPhase.WaitingForRecovery) { Request(); return 0; }
            if (Phase == SessionPhase.Downloading)
            {
                // 已收到的同帧权威哈希与元数据冲突时，禁止安装和发布。
                if (verifier != null && expectedSnapshot.HasValue &&
                    verifier.TryExpected(candidateStep, out ulong known) && known != expectedSnapshot.Value)
                {
                    Compare(candidateStep, VerificationResult.Conflict, true);
                    CorrectIfNeeded();
                    return 0;
                }
                long installing = SnapshotToken;
                SnapshotInstallStatus status;
                try { status = recovery!.PollInstallRealtime(Driver, now, background, expectedSnapshot); }
                catch (SnapshotRollbackException ex)
                {
                    Fail(SessionError.SnapshotRollbackFailed, ex);
                    return 0;
                }
                if (Phase != SessionPhase.Downloading || installing != SnapshotToken) return 0;
                Metrics.RecoveryTiming.InstallSeconds += recovery!.InstallSeconds;
                Metrics.RecoveryTiming.VerifySeconds += recovery.InlineChecksumSeconds;
                if (status == SnapshotInstallStatus.HashMismatch)
                {
                    Compare(candidateStep, VerificationResult.Mismatch, true);
                    CorrectIfNeeded();
                }
                else if (status == SnapshotInstallStatus.Rejected)
                {
                    LastError = SessionError.SnapshotRejected;
                    DownloadFailed(SnapshotToken);
                }
                else if (status == SnapshotInstallStatus.Installed)
                {
                    target = Math.Max(candidateTarget, Math.Max(target, Driver.SealedThrough));
                    if (verifier != null && expectedSnapshot.HasValue)
                    {
                        uint step = Driver.ConfirmedStep;
                        Metrics.LastVerifiedStep = step;
                        Compare(step, verifier.Remote(step, expectedSnapshot.Value), true);
                        Compare(step, verifier.Local(step, expectedSnapshot.Value), true);
                        if (CorrectIfNeeded()) return 0;
                    }
                    nextRepair = now;
                    lastProgress = now;
                    Change(SessionPhase.CatchingUp);
                }
                // 安装和追帧分在两次 Update，避免叠加尖峰。
                return 0;
            }
            if (Phase != SessionPhase.CatchingUp) return 0;
            int steps = recovery!.AdvanceRealtime(Driver, overloaded ? 1 : budget, now);
            if (steps > 0) lastProgress = now;
            if (Phase != SessionPhase.CatchingUp || CorrectIfNeeded()) return steps;
            long reconciling = Stopwatch.GetTimestamp();
            bool completed = recovery.TryCompleteRealtime(Driver, target, now);
            if (Phase != SessionPhase.CatchingUp) return steps;
            if (completed)
            {
                Metrics.RecoveryTiming.ReconciliationSeconds =
                    (Stopwatch.GetTimestamp() - reconciling) / (double)Stopwatch.Frequency;
                Detach();
                lastRecoveryAttempt = attempts;
                attempts = 0;
                Metrics.Recoveries++;
                Metrics.RecoverySeconds = now - recoveryStarted;
                Metrics.RecoveryTiming.MarkPlayable();
                Change(SessionPhase.Online);
            }
            else if (now >= nextRepair || (steps > 0 && Driver.ConfirmedStep >= requestedThrough))
            {
                // 一次只补最早的连续缺口，按间隔重查以避免重复请求。
                if (recovery.TryFirstGap(Driver.ConfirmedStep, target, now, out var gap))
                {
                    uint end = (uint)Math.Min((ulong)gap.End, (ulong)gap.Start + RealtimeFrameWire.MaxRepairBatchSteps - 1);
                    nextRepair = now + 0.2;
                    requestedThrough = end;
                    connection.SendRepairRange(gap.Start, end);
                }
            }
            return steps;
        }

        private void Detach()
        {
            connection.AttachRecovery(null);
            Driver.CancelAdvance();
            recovery?.Retire();
            trimAfter = now + RecoveryCacheIdleSeconds;
        }

        public void Dispose()
        {
            if (Phase == SessionPhase.Closed) return;
            inputs?.Dispose();
            Driver.CallbackError = null;
            connection.inputHistoryUnavailable.Error = null;
            Driver.ConfirmedFrameApplied -= Sample;
            Driver.SnapshotInstalled -= OnSnapshotInstalled;
            Driver.SnapshotRequired -= StartRecovery;
            connection.MissingHistory -= ReplaceUnavailable;
            connection.RecoveryProgress -= ObserveProgress;
            bool active = Phase != SessionPhase.Backoff && Phase != SessionPhase.Failed;
            Detach();
            TrimRecoveryCache();
            recovery = null;
            Change(SessionPhase.Closed);
            if (active) Release(ConnectionToken);
        }
    }
}
