#nullable enable
using System;

namespace Horai
{
    /// <summary>按身份和原序号幂等持久化完整请求。只有可在进程重启后继续核对才返回 true。禁止重入。</summary>
    public interface IUncertainInputResolver
    {
        bool TryPersist(SessionIdentity owner, RealtimeInputRequest input);
    }

    public enum HoraiTraceKind
    {
        Created, Persisted, Sent, SendFailed, Retry, Accepted, Completed, Acknowledged,
        RecoveryQueued, SnapshotRequested, Downloading, Downloaded, Installed, RecoveryCompleted, StorageFailed
    }

    public interface IHoraiTraceSink
    {
        // 只复制事件，不可重入 SDK，持久化或上传应在宿主队列上异步完成。
        void Record(in HoraiTraceEvent item);
    }

    public readonly struct HoraiTraceEvent
    {
        public readonly HoraiTraceKind Kind;
        public readonly string Match;
        public readonly int Actor, Attempt;
        public readonly long Timestamp, Request;
        public readonly ushort Generation;
        public readonly uint Sequence, Step, Transfer;
        public readonly InputDisposition Disposition;
        internal HoraiTraceEvent(HoraiTraceKind kind, SessionIdentity identity, int attempt,
            long request, ushort generation, uint sequence, uint step, uint transfer, InputDisposition disposition)
        {
            Timestamp=System.Diagnostics.Stopwatch.GetTimestamp();
            Kind=kind; Match=identity.Match; Actor=identity.Actor; Attempt=attempt;
            Request=request; Generation=generation; Sequence=sequence; Step=step;
            Transfer=transfer; Disposition=disposition;
        }
    }

    public readonly struct ClientHealth
    {
        public readonly HoraiHealth Health;
        public readonly SessionPhase Phase;
        public readonly SessionError LastError;
        public readonly int InputCapacity, PendingCount, UnacknowledgedResults, RecoveryAttempt;
        public readonly uint LastConfirmedStep, LastVerifiedStep;
        public readonly bool CanSubmit, CanPredict, StorageAvailable, GenerationNearLimit;
        internal ClientHealth(HoraiHealth health, SessionPhase phase, SessionError error,
            int capacity, int pending, int results, int attempt, uint confirmed, uint verified,
            bool submit, bool predict, bool storage, bool nearLimit)
        {
            Health=health; Phase=phase; LastError=error; InputCapacity=capacity; PendingCount=pending;
            UnacknowledgedResults=results; RecoveryAttempt=attempt; LastConfirmedStep=confirmed;
            LastVerifiedStep=verified; CanSubmit=submit; CanPredict=predict;
            StorageAvailable=storage; GenerationNearLimit=nearLimit;
        }
    }

    public enum HoraiHealth { Healthy, Recovering, Degraded, InputFrozen, StorageUnavailable, Failed, Closed }

    // 只暴露诊断元数据，Predicted 表示本次进程曾登记预测，并非规则执行成功。
    public readonly struct InputStatus
    {
        public readonly uint Sequence, SubmitStep, ExpireStep, ExecutionStep;
        public readonly int RetryCount;
        public readonly bool Predicted, QueryOnly, Completed;
        public readonly bool RestoredFromJournal, HasRetryHistory;
        public readonly InputDisposition Disposition;

        internal InputStatus(RealtimeInputRequest input, InputRuling? ruling, int retries,
            bool predicted, bool queryOnly, bool completed, bool restored = false, bool hasRetries = true)
        {
            Sequence = input.Sequence;
            SubmitStep = input.SubmitStep;
            ExpireStep = input.ExpireStep;
            ExecutionStep = ruling?.ExecutionStep ?? 0;
            Disposition = ruling?.Disposition ?? InputDisposition.Unknown;
            RetryCount = retries;
            Predicted = predicted;
            QueryOnly = queryOnly;
            Completed = completed;
            RestoredFromJournal = restored;
            HasRetryHistory = hasRetries;
        }
    }

    public readonly struct InputTrace
    {
        public readonly string Match;
        public readonly int Actor, RecoveryAttempt;
        public readonly ushort Generation;
        public readonly long Epoch, Revision;
        public readonly uint Sequence, ExecutionStep, Transfer;

        internal InputTrace(SessionIdentity identity, ushort generation, InputStatus input,
            long epoch, long revision, uint transfer, int attempt)
        {
            Match = identity.Match;
            Actor = identity.Actor;
            Generation = generation;
            Epoch = epoch;
            Revision = revision;
            Sequence = input.Sequence;
            ExecutionStep = input.ExecutionStep;
            Transfer = transfer;
            RecoveryAttempt = attempt;
        }
    }

    /// <summary>单线程驱动的一局客户端。宿主负责鉴权和传输，客户端负责会话及该身份的输入生命周期。</summary>
    public sealed class HoraiClient<TRule> : IDisposable where TRule : class, IFixedStepRule
    {
        private readonly PendingInputManager? pending;
        private readonly string inputDomain;
        private double now;
        private bool updating, journalRequired;
        private readonly int capacity;
        private readonly bool hasPrediction;
        private bool tracing;
        public IHoraiTraceSink? TraceSink { get; set; }
        public long TraceErrors { get; private set; }

        private void Trace(HoraiTraceKind kind, uint sequence, InputDisposition disposition)
        {
            var sink=TraceSink;
            if (sink==null || tracing) return;
            tracing=true;
            try
            {
                var item=new HoraiTraceEvent(kind,Identity,Session.RecoveryAttempt,Session.SnapshotToken,
                    Session.Generation,sequence,Session.Driver.ConfirmedStep,Session.TraceTransfer,disposition);
                sink.Record(in item);
            }
            catch (Exception) { TraceErrors++; }
            finally { tracing=false; }
        }

        // 描述当前准入条件，不保证任意目标步或参数都合法。
        /// <summary>读取此刻的连接、输入和校验进度。可提交与可预测是不同条件，存储可用仅表示当前没有已知故障。</summary>
        public ClientHealth GetHealthSnapshot()
        {
            bool submit=pending!=null && Phase==SessionPhase.Online && !pending.Full &&
                !journalRequired && JournalError==null && pending.SequenceWatermark!=uint.MaxValue;
            return new ClientHealth(Health,Phase,Session.LastError,capacity,PendingCount,pending?.results?.Count??0,
                Session.RecoveryAttempt,Session.Driver.ConfirmedStep,Session.Metrics.LastVerifiedStep,submit,
                submit && pending?.Writer == null && hasPrediction && !Session.Driver.Advancing && !Session.Driver.RecoveryPending,
                JournalError==null && !journalRequired,Session.GenerationNearLimit);
        }

        /// <summary>用于接入网络事件、收包和诊断。统一由客户端驱动 Update。</summary>
        public HoraiSession<TRule> Session { get; }
        public SessionIdentity Identity { get; }
        public uint Features { get; }
        public SessionPhase Phase => Session.Phase;
        public HoraiHealth Health =>
            Phase == SessionPhase.Closed ? HoraiHealth.Closed :
            Phase == SessionPhase.Failed ? HoraiHealth.Failed :
            JournalError != null ? HoraiHealth.StorageUnavailable :
            journalRequired || pending?.SequenceWatermark == uint.MaxValue ? HoraiHealth.InputFrozen :
            Phase != SessionPhase.Online || Session.Driver.RecoveryPending ? HoraiHealth.Recovering :
            pending?.Full == true || Session.GenerationNearLimit ? HoraiHealth.Degraded : HoraiHealth.Healthy;

        /// <summary>按原序号查询本地记录。未找到时可能是历史已淘汰，不能据此重新发起同一笔业务。</summary>
        public bool TryGetInputStatus(uint sequence, out InputStatus status)
        {
            status = default;
            return pending != null && pending.Status(sequence, out status);
        }

        // 任期、提交版本和下载 ID 由可信宿主从本次事件记录中传入。
        public InputTrace CaptureTrace(InputStatus input, long epoch, long revision, uint transfer) =>
            new InputTrace(Identity, Session.Generation, input, epoch, revision, transfer, Session.RecoveryAttempt);

        public Exception? JournalError => pending?.JournalError;

        /// <summary>可选的持久化结果队列。业务按身份与序号幂等处理，成功后依次确认。</summary>
        public bool EnableResultJournal(Action<byte[]> save, ReadOnlySpan<byte> latest)
        {
            if (save == null) throw new ArgumentNullException(nameof(save));
            if (pending == null || pending.SaveJournal != null) return false;
            pending.results = new System.Collections.Generic.List<(RealtimeInputRequest, InputRuling)>();
            if (EnableInputJournal(save, latest)) return true;
            pending.results = null;
            return false;
        }

        /// <summary>仅后台刷盘。提交返回接管，Update 消费成功屏障后发送；此模式不登记即时预测。</summary>
        public bool EnableBackgroundResultJournal(Action<byte[]> save, ReadOnlySpan<byte> latest)
        {
            if (save == null) throw new ArgumentNullException(nameof(save));
            var writer=new PendingInputManager.BackgroundWriter(save);
            if (!EnableResultJournal(writer.Schedule,latest)) return false;
            pending!.Writer=writer;
            pending.Generation=()=>Session.Generation;
            pending.VisibleResults=pending.results!.Count;
            return true;
        }

        /// <summary>等待已入队的写入。复用同一路径前必须等待旧写者退出，错误以异常报告。</summary>
        public System.Threading.Tasks.Task FlushJournalAsync() =>
            pending?.Writer?.Flush() ?? System.Threading.Tasks.Task.CompletedTask;

        /// <summary>返回 true 仅表示确认已排队。等落盘后由 Update 发送 Acknowledged。</summary>
        public bool TryQueueAcknowledgements(ReadOnlySpan<uint> sequences) =>
            !transferring && !tracing && pending?.Writer != null && pending.AcknowledgeBatch(sequences);

        /// <summary>查看最早一条可交付结果，不移出队列。业务持久化完成后再确认，否则重启可能丢失待处理结果。</summary>
        public bool TryPeekResult(out RealtimeInputRequest input, out InputRuling ruling)
        {
            return TryPeekResultAt(0,out input,out ruling);
        }

        /// <summary>按从零开始的队列位置查看结果。后台写入时，只开放已经落盘且由 Update 发布的部分。</summary>
        public bool TryPeekResultAt(int index, out RealtimeInputRequest input, out InputRuling ruling)
        {
            input = default;
            ruling = default;
            var queue = pending?.results;
            if (queue == null || (pending!.Writer != null && index >= pending.VisibleResults) || (uint)index >= (uint)queue.Count || JournalError != null) return false;
            (input, ruling) = queue[index];
            return true;
        }

        private bool transferring;

        /// <summary>仅移交队首的未决结果。外部存储成功而本地确认失败时，重启会重复移交。</summary>
        public bool TryTransferUncertain(IUncertainInputResolver resolver)
        {
            if (resolver == null) throw new ArgumentNullException(nameof(resolver));
            if (pending?.Writer != null || transferring || !TryPeekResult(out var input, out var ruling) ||
                ruling.Disposition != InputDisposition.NeedsQuery) return false;
            transferring = true;
            try
            {
                return resolver.TryPersist(Identity, input) && pending!.Acknowledge(input.Sequence);
            }
            finally { transferring = false; }
        }

        /// <summary>仅在业务已持久化整个队首前缀后调用。失败时从可信日志重新核对。</summary>
        public bool AcknowledgeResults(ReadOnlySpan<uint> sequences) =>
            !transferring && pending != null && pending.Writer == null && pending.AcknowledgeBatch(sequences);

        /// <summary>同步模式下确认一条队首结果。后台模式改用 TryQueueAcknowledgements。</summary>
        public bool AcknowledgeResult(uint sequence) => !transferring && pending?.Writer == null && pending?.Acknowledge(sequence) == true;

        /// <summary>仅在接收网络输入和第一次提交前启用。提供可信最新日志或新局的空字节。
        /// save 必须同步原子持久化完整镜像，失败抛异常，禁止重入。不得在旧局用空日志重置序号。</summary>
        public bool EnableInputJournal(Action<byte[]> save, ReadOnlySpan<byte> latest)
        {
            if (save == null) throw new ArgumentNullException(nameof(save));
            if (pending == null || pending.SaveJournal != null || pending.SequenceWatermark != 0 ||
                (Features & SessionContract.VerifiedQueries) == 0 ||
                (Features & SessionContract.RecoveryEvidence) == 0 || updating) return false;
            journalRequired = true;
            if (!latest.IsEmpty && !TryRestoreInputState(latest)) return false;
            pending.SaveJournal = () => save(ExportInputState());
            journalRequired = false;
            return true;
        }

        public int PendingCount => pending?.PendingCount ?? 0;
        /// <summary>原序号的输入跟踪已经结束。根据裁定区分执行、拒绝与过期。
        /// 普通模式通过此事件通知，只有启用结果日志才提供可确认队列。实际得分读取确认状态。</summary>
        public event Action<RealtimeInputRequest, InputRuling>? InputCompleted
        {
            add { if (pending != null) pending.Completed += value; }
            remove { if (pending != null) pending.Completed -= value; }
        }

        // 保留已编译调用方使用的 int 签名。新调用方省略间隔时由契约决定。
        public HoraiClient(HoraiOptions options, SessionContract local, SessionContract remote,
            SessionIdentity authenticated, ushort generation, Func<ArraySegment<byte>, bool, bool> send,
            TRule authority, TRule? prediction, int verificationInterval,
            int pendingCapacity = 64, bool backgroundVerification = true)
            : this(options, local, remote, authenticated, generation, send, authority, prediction,
                (int?)verificationInterval, pendingCapacity, backgroundVerification) { }

        public HoraiClient(HoraiOptions options, SessionContract local, SessionContract remote,
            SessionIdentity authenticated, ushort generation, Func<ArraySegment<byte>, bool, bool> send,
            TRule authority, TRule? prediction = null, int? verificationInterval = null,
            int pendingCapacity = 64, bool backgroundVerification = true)
        {
            if (options == null) throw new ArgumentNullException(nameof(options));
            Identity = authenticated ?? throw new ArgumentNullException(nameof(authenticated));
            Session = options.OpenChecked(local, remote, generation, send, authority, prediction, backgroundVerification);
            try
            {
                // 使用长度前缀消除标识中分隔符的歧义。玩家槽由管理器另行校验。
                inputDomain = FormattableString.Invariant($"HoraiClient/1/{Identity.Match.Length}:{Identity.Match}{Identity.Principal.Length}:{Identity.Principal}{Identity.Visibility.Length}:{Identity.Visibility}{local.Encode()}");
                Features = local.Features;
                Session.BindIdentity(Identity);
                Session.TraceEvent = Trace;
                hasPrediction = prediction != null;
                if (verificationInterval.HasValue && verificationInterval.Value != local.VerificationInterval)
                    throw new ArgumentException("Verification interval differs from contract.", nameof(verificationInterval));
                Session.EnableVerification(local.VerificationInterval);
                if (Identity.Actor >= 0)
                {
                    pending = Session.AttachPendingInputs(Identity.Actor, pendingCapacity);
                    pending.TrackResults();
                    pending.TraceEvent = Trace;
                    capacity = pendingCapacity;
                }
            }
            catch
            {
                Session.Dispose();
                throw;
            }
        }

        /// <summary>成功仅表示已接管原请求。以最近一次 Update 的时间开始计时。</summary>
        public bool TrySubmit(uint submitStep, uint expireStep, int action, int argument, out uint sequence) =>
            Submit(submitStep, expireStep, action, argument, false, out sequence, out _);

        /// <summary>返回值同 TrySubmit。predicted 仅表示已登记本地预测，未登记也不能重复提交。</summary>
        public bool TrySubmitPredicted(uint submitStep, uint expireStep, int action, int argument,
            out uint sequence, out bool predicted) =>
            Submit(submitStep, expireStep, action, argument, true, out sequence, out predicted);

        private bool Submit(uint submitStep, uint expireStep, int action, int argument, bool predict,
            out uint sequence, out bool predicted)
        {
            predicted = false;
            sequence = 0;
            if (tracing || journalRequired || pending == null || pending.SequenceWatermark == uint.MaxValue) return false;
            // 管理器入槽时同步推进水位。拒绝入槽不消耗序号，发送失败仍保留原请求。
            uint next = pending.SequenceWatermark + 1;
            ushort generation = Session.Generation;
            var input = new RealtimeInputRequest(next, submitStep, expireStep, action, argument);
            if (!pending.TrySubmit(input, now, out bool sent))
                return false;
            sequence = next;
            if (predict && sent && Phase == SessionPhase.Online && Session.Generation == generation &&
                !Session.Driver.RecoveryPending && !Session.Driver.Advancing && pending.CanPredict(next))
            {
                Span<OrderedCommand> command = stackalloc OrderedCommand[1];
                command[0] = new OrderedCommand(Identity.Actor, next, action, argument);
                // 传输已接管，预测规则故障不能被解释为提交失败。保留原序号给新会话核实。
                try { predicted = Session.Driver.QueuePrediction(submitStep, expireStep, command); }
                catch (Exception error) { Session.PredictionFailed(error); }
                if (predicted) pending.MarkPredicted(next);
            }
            return true;
        }

        /// <summary>宿主负责在可信存储中原子保存。普通网络重连不需要导出或重新创建客户端。</summary>
        public byte[] ExportInputState() =>
            (pending ?? throw new InvalidOperationException("Spectators have no input state.")).ExportState(inputDomain, now);

        /// <summary>进程重启后先更新单调时钟，在首次提交前恢复。旧输入只查询，不能据此补发新命令。</summary>
        public bool TryRestoreInputState(ReadOnlySpan<byte> state) =>
            pending != null && pending.SaveJournal == null && pending.TryRestoreState(inputDomain, state, now);

        /// <summary>每个渲染帧调用一次，传入单调时间和本次经过的秒数。断线期间仍要驱动，才能处理退避、恢复和待定请求。</summary>
        public int Update(double seconds, double elapsed, bool overloaded = false)
        {
            if (updating) return 0;
            if (!(seconds >= now) || double.IsInfinity(seconds) || !(elapsed >= 0) || double.IsInfinity(elapsed))
                throw new ArgumentOutOfRangeException(nameof(seconds));
            updating = true;
            now = seconds;
            try
            {
                int steps = Session.Update(seconds, elapsed, overloaded);
                pending?.Update(seconds, Session.Driver.SealedThrough);
                return steps;
            }
            finally { updating = false; }
        }

        /// <summary>用本次重连令牌、已核验的原身份和更大连接代次接管。恢复流程启动后仍需等待快照和追帧。</summary>
        public AuthenticationResult Reconnect(long owner, SessionIdentity authenticated, SessionContract remote,
            ushort generation, Func<ArraySegment<byte>, bool, bool> send) =>
            Session.ValidateReconnectIdentity(owner, authenticated)
                ? Session.AuthenticatedDetailed(owner, generation, send, remote)
                : new AuthenticationResult(false, false, Phase);

        /// <summary>为当前请求登记传输元数据和同一帧的权威哈希。成功后按分块编号向 Session.Chunk 交付内容。</summary>
        public bool BeginVerifiedSnapshot(long request, SnapshotTransfer transfer, uint sealedThrough, ulong expectedStateHash) =>
            Session.BeginVerifiedSnapshot(request, transfer, sealedThrough, expectedStateHash);

        /// <summary>在线时直接安装已授权的完整状态。下载恢复期间请走 BeginVerifiedSnapshot 和分块接口。</summary>
        public bool InstallVerifiedSnapshot(long owner, uint step, ReadOnlySpan<byte> state, ulong expectedStateHash) =>
            Session.InstallVerifiedSnapshot(owner, step, state, expectedStateHash);

        /// <summary>停止会话驱动。使用后台日志时，复用日志路径前还要等待 FlushJournalAsync 完成。</summary>
        public void Dispose() => Session.Dispose();
    }
}
