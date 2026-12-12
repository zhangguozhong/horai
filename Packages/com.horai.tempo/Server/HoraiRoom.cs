#nullable enable
using System;

namespace Horai.Server
{
    /// <summary>只读观察刚提交的完整快照，切片仅在回调内有效。禁止重入房间或执行外部结算。</summary>
    public delegate void CommittedStepObserver(uint step, ReadOnlySpan<byte> state, ulong hash);

    /// <summary>同步消费或复制补帧消息。返回 false 停止发送，回调不得重入房间。</summary>
    public delegate bool RepairSender(ReadOnlySpan<byte> packet);

    /// <summary>房间准入策略。超前帧数只用于容差，不按目标帧调度。</summary>
    public sealed class HoraiInputLimits
    {
        public int MatchCommandLimit { get; }
        public int CommandsPerActorPerStep { get; }
        public int MaxLeadSteps { get; }

        public HoraiInputLimits(int matchCommandLimit = int.MaxValue,
            int commandsPerActorPerStep = int.MaxValue, int maxLeadSteps = 0)
        {
            if (matchCommandLimit < 1) throw new ArgumentOutOfRangeException(nameof(matchCommandLimit));
            if (commandsPerActorPerStep < 1) throw new ArgumentOutOfRangeException(nameof(commandsPerActorPerStep));
            if (maxLeadSteps < 0) throw new ArgumentOutOfRangeException(nameof(maxLeadSteps));
            MatchCommandLimit = matchCommandLimit;
            CommandsPerActorPerStep = commandsPerActorPerStep;
            MaxLeadSteps = maxLeadSteps;
        }

        // 默认策略沿用旧镜像身份。非默认必须精确匹配，接管时不能静默修改准入策略。
        internal string Suffix => MatchCommandLimit == int.MaxValue &&
            CommandsPerActorPerStep == int.MaxValue && MaxLeadSteps == 0 ? string.Empty :
            FormattableString.Invariant($"/limits/{MatchCommandLimit}/{CommandsPerActorPerStep}/{MaxLeadSteps}");
    }

    /// <summary>使用已绑定的会话契约作为帧率、容量和快照长度的唯一来源。</summary>
    public sealed class HoraiRoomOptions
    {
        public SessionContract Contract { get; }
        public int Actors { get; }
        public int HistorySteps { get; }
        public HoraiInputLimits InputLimits { get; }
        public TimeSpan Idle { get; }
        public TimeSpan Retention { get; }

        public HoraiRoomOptions(SessionContract contract, int actors, TimeSpan idle, TimeSpan retention,
            int historySteps = 64)
            : this(contract, actors, idle, retention, new HoraiInputLimits(), historySteps) { }

        public HoraiRoomOptions(SessionContract contract, int actors, TimeSpan idle, TimeSpan retention,
            HoraiInputLimits inputLimits, int historySteps = 64)
        {
            InputLimits = inputLimits ?? throw new ArgumentNullException(nameof(inputLimits));
            if (contract == null || contract.Protocol != 1 || contract.CommandsPerFrame == 0)
                throw new ArgumentException("Expected a bound protocol v1 contract.", nameof(contract));
            if (actors < 1) throw new ArgumentOutOfRangeException(nameof(actors));
            if (idle < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(idle));
            if (retention < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(retention));
            // 一次 Poll 后所有新帧都必须还能读取。
            if (historySteps < RoomLifecycle.MaxCatchUpSteps) throw new ArgumentOutOfRangeException(nameof(historySteps));
            Contract = contract;
            Actors = actors;
            Idle = idle;
            Retention = retention;
            HistorySteps = historySteps;
        }

        internal string Identity => FormattableString.Invariant($"{Contract.Encode()}/{Actors}/{HistorySteps}{InputLimits.Suffix}");
    }

    /// <summary>可交给 RoomManager 托管的单写者房间。宿主串行驱动，回调不得重入。</summary>
    public sealed class HoraiRoom : IDisposable
    {
        private readonly string match;
        private readonly HoraiRoomOptions options;
        private readonly CommittedRoom committed;
        private readonly RoomLifecycle lifecycle;
        private readonly RealtimeInputConnection?[] inputs;
        private readonly (uint Step, ulong Hash)[] samples;
        private bool firstAfterOpen, disposed;
        private TimeSpan pollTime;
        private CommittedStepObserver? observer;
        private bool observing;
        private readonly IRoomContinuity? continuity;
        private RoomStage? stage;
        public bool ReadyForAdmission => !disposed && !firstAfterOpen && !NeedsReload &&
            Phase != RoomPhase.Closing && Phase != RoomPhase.Closed;
        private readonly Action validateTransfer;

        public RoomPhase Phase => lifecycle.Phase;
        public long DebtSteps => lifecycle.DebtSteps;
        public bool IsOverloaded => lifecycle.IsOverloaded;
        public bool NeedsReload => committed.NeedsReload;
        public uint Step => committed.Step;

        /// <summary>已提交的玩法状态达到终局，或单局步号耗尽。终局仍可在保留期内换代和查询。</summary>
        public bool IsTerminal { get { CheckOpen(); return committed.IsTerminal; } }

        /// <summary>上次成功提交的连接代次。未绑定时为 0，重开后应签发更大的代次，不能回绕。</summary>
        public ushort LastGeneration(int actor) { CheckOpen(); return committed.LastGeneration(actor); }

        /// <summary>将完整已提交状态复制到调用者缓冲区。与 Step、StateHash 在同一串行轮次读取。</summary>
        public void CopyCommittedState(Span<byte> destination)
        {
            CheckOpen();
            var state = committed.BorrowSnapshot();
            if (destination.Length != state.Length) throw new ArgumentException("Expected the exact snapshot size.", nameof(destination));
            state.CopyTo(destination);
        }

        /// <summary>为新对局创建房间。由宿主提供规则工厂和存储，同一对局接管时使用 Open。</summary>
        public static HoraiRoom Create(string match, HoraiRoomOptions options, IRoomCheckpointStore store,
            Func<IFixedStepRule> factory, IRoomLease? lease = null, Func<bool>? needsDrain = null,
            Func<bool>? tryClose = null) =>
            new HoraiRoom(match, options, store, factory, lease, needsDrain, tryClose, false);

        /// <summary>从持久化记录恢复房间。首次接纳连接前先用真实在线情况调用 Poll，让生命周期恢复到当前阶段。</summary>
        public static HoraiRoom Open(string match, HoraiRoomOptions options, IRoomCheckpointStore store,
            Func<IFixedStepRule> factory, IRoomLease? lease = null, Func<bool>? needsDrain = null,
            Func<bool>? tryClose = null) =>
            new HoraiRoom(match, options, store, factory, lease, needsDrain, tryClose, true);

        /// <summary>仅用于已由宿主核实原始生命周期配置的旧局。首次规则或绑定提交升级身份。</summary>
        public static HoraiRoom OpenLegacy(string match, HoraiRoomOptions options, IRoomCheckpointStore store,
            Func<IFixedStepRule> factory, Func<bool> tryClose, IRoomLease? lease = null, Func<bool>? needsDrain = null) =>
            new HoraiRoom(match, options, store, factory, lease, needsDrain,
                tryClose ?? throw new ArgumentNullException(nameof(tryClose)), true, true);

        private HoraiRoom(string match, HoraiRoomOptions options, IRoomCheckpointStore store,
            Func<IFixedStepRule> factory, IRoomLease? lease, Func<bool>? needsDrain, Func<bool>? tryClose, bool reopen, bool legacy = false)
        {
            this.match = match;
            validateTransfer = CheckActive;
            continuity = lease as IRoomContinuity;
            if (continuity != null)
            {
                if (!continuity.IsCurrent) throw new InvalidOperationException("Not owner");
                stage = continuity.ReadStage(match);
                if (stage?.Phase == RoomPhase.Closed || (!reopen && stage.HasValue))
                    throw new InvalidOperationException("Room already exists or closed");
            }
            this.options = options ?? throw new ArgumentNullException(nameof(options));
            if (factory == null) throw new ArgumentNullException(nameof(factory));
            IFixedStepRule NewRule()
            {
                var rule = factory();
                if (rule == null || rule.SnapshotSize != options.Contract.SnapshotBytes)
                    throw new InvalidOperationException("Rule snapshot size differs from contract.");
                return rule;
            }

            samples = new (uint, ulong)[options.HistorySteps];
            inputs = new RealtimeInputConnection?[options.Actors];
            // 回调是否必需属于原局契约。接管者不得省略原有的排空和结算逻辑。
            string identity = options.Identity + FormattableString.Invariant(
                $"/policy/1/{options.Idle.Ticks}/{options.Retention.Ticks}/{needsDrain != null}/{tryClose != null}");
            committed = reopen
                ? CommittedRoom.OpenChecked(match, identity, legacy ? options.Identity : identity, store, NewRule, lease!)
                : CommittedRoom.Create(match, identity, store, NewRule,
                    new AuthoritativeRoom(options.Actors, options.Contract.CommandsPerFrame,
                        options.InputLimits.MatchCommandLimit, options.InputLimits.CommandsPerActorPerStep,
                        options.InputLimits.MaxLeadSteps), options.HistorySteps, lease!);
            firstAfterOpen = reopen;
            if (reopen)
            {
                committed.ResetTimeOrigin();
                RecordSample(committed.Step);
            }
            lifecycle = new RoomLifecycle(options.Contract.TickRate, options.Idle, options.Retention,
                Advance, () => committed.HasPending || (needsDrain?.Invoke() ?? false), () =>
                {
                    // 先记录关房意图。若外部结算完成后进程退出，接管方可能再次调用关闭回调，业务侧要按对局去重。
                    SaveStage(RoomPhase.Closing);
                    return tryClose?.Invoke() ?? true;
                });
        }

        private void CheckOpen()
        {
            if (observing) throw new InvalidOperationException("A synchronous callback must not reenter the room.");
            if (disposed) throw new ObjectDisposedException(nameof(HoraiRoom));
            if (Phase == RoomPhase.Closed) throw new InvalidOperationException("Room closed.");
        }

        private void CheckActive()
        {
            CheckOpen();
            _ = committed.Step; // 同时检查任期，空轮询和绑定也必须受保护。
        }

        private bool Advance()
        {
            var frame = committed.CommitNext(pollTime.TotalSeconds);
            RecordSample(frame.Step);
            if (committed.IsTerminal) lifecycle.EndSteps(pollTime);
            if (observer != null)
            {
                observing = true;
                try { observer(frame.Step, committed.BorrowSnapshot(), committed.StateHash()); }
                // 此步已落盘，外层循环不能将异常当成未提交而直接重算。
                catch { committed.Freeze(); throw; }
                finally { observing = false; }
            }
            return true;
        }

        private void RecordSample(uint step)
        {
            if (step != 0 && step % options.Contract.VerificationInterval == 0)
                samples[step % samples.Length] = (step, committed.StateHash());
        }

        /// <summary>按步号读取最近 HistorySteps 帧内的已提交样本。重新打开时只能恢复当前帧。</summary>
        public bool TryGetStateHash(uint step, out ulong hash)
        {
            CheckOpen();
            uint latest = committed.Step;
            var sample = samples[step % samples.Length];
            if (step != 0 && step <= latest && latest - step < samples.Length && sample.Step == step)
            {
                hash = sample.Hash;
                return true;
            }
            hash = 0;
            return false;
        }

        /// <summary>由房间调度线程串行调用，传入单调时间和是否有人在线。返回本轮推进步数，可能为零或多步。</summary>
        public int Poll(TimeSpan now, bool occupied) => Poll(now, occupied, null);

        /// <summary>需要逐步取证时指定同步观察者。每个成功提交只回调一次，观察者抛错后须重开房间。</summary>
        public int Poll(TimeSpan now, bool occupied, CommittedStepObserver? onCommitted)
        {
            CheckOpen();
            observer = onCommitted;
            try { return PollCore(now, occupied); }
            finally { observer = null; }
        }

        private int PollCore(TimeSpan now, bool occupied)
        {
            bool terminal = committed.IsTerminal;
            if (now < pollTime) throw new ArgumentOutOfRangeException(nameof(now));
            pollTime = now;
            if (firstAfterOpen && stage?.Phase == RoomPhase.Retained && !committed.HasPending)
            {
                var age = continuity!.UtcNow - stage.Value.Since;
                lifecycle.ResumeRetention(now, age < TimeSpan.Zero ? TimeSpan.Zero : age);

            }
            if (firstAfterOpen && !occupied && stage?.Phase == RoomPhase.Idle)
            {
                var age = continuity!.UtcNow - stage.Value.Since;
                lifecycle.ResumeIdle(now, age < TimeSpan.Zero ? TimeSpan.Zero : age);
            }
            if (firstAfterOpen && stage?.Phase == RoomPhase.Closing) lifecycle.ResumeClosing(now);
            else if (terminal && Phase != RoomPhase.Closing) lifecycle.EndSteps(now);
            else if (firstAfterOpen && !occupied && Phase == RoomPhase.Waiting) lifecycle.ResumeVacant(now);
            firstAfterOpen = false;
            int count = lifecycle.Poll(now, occupied);
            SaveStage(Phase);
            return count;
        }

        private void SaveStage(RoomPhase phase)
        {
            if (continuity != null && stage?.Phase != phase)
            {
                try
                {
                    var mark = new RoomStage(phase, continuity.UtcNow);
                    if (!continuity.TrySaveStage(match, committed.Revision, mark))
                        throw new InvalidOperationException("Stage write rejected");
                    stage = mark;
                }
                catch { Freeze(); throw; }
            }
        }

        /// <summary>宿主先完成身份验证，再将玩家席位、连接代次和协商契约绑定。不能直接信任客户端自报的席位。</summary>
        public bool Bind(int actor, ushort generation, SessionContract peer)
        {
            CheckActive();
            if (!ReadyForAdmission || (uint)actor >= inputs.Length || generation == 0 || !options.Contract.Matches(peer)) return false;
            if (!committed.TryBindGeneration(actor, generation, inputs.Length)) return false;
            var input = inputs[actor];
            if (input != null) return input.RebindGeneration(generation);
            inputs[actor] = new RealtimeInputConnection(committed, actor, generation, options.Contract);
            return true;
        }

        /// <summary>处理绑定玩家的输入或查询。将有效回复单独发给请求方，其他玩家通过确认帧获取执行顺序。</summary>
        public bool TryWriteReply(int actor, ReadOnlySpan<byte> request, bool reliable, Span<byte> reply, out int written)
        {
            written = 0;
            CheckActive();
            if ((uint)actor >= inputs.Length || inputs[actor] is not RealtimeInputConnection input) return false;
            bool running = Phase == RoomPhase.Running;
            bool terminal = committed.IsTerminal;
            return input.TryWriteRoomReply(request, reliable, reply, out written,
                running && !IsOverloaded && !terminal, running && IsOverloaded, terminal);
        }

        /// <summary>为目标连接编码已提交的帧。同一帧发给不同玩家时，包头使用各自的连接代次和传输序号。</summary>
        public int WriteFrame(uint step, ushort generation, ushort sequence, Span<byte> packet)
        {
            CheckOpen();
            return committed.WriteFrame(step, generation, sequence, packet);
        }

        /// <summary>从留存历史编码可靠补帧。返回零时没有可发送的包，宿主需检查缓冲容量及请求帧是否仍在窗口内。</summary>
        public int WriteRepair(uint step, ushort generation, Span<byte> packet)
        {
            CheckOpen();
            return committed.WriteRepair(step, generation, packet);
        }

        /// <summary>
        /// 处理已校验连接、信道与消息类型的 Repair 载荷。遇到第一个缺失步时发送不可用通知并停止。
        /// scratch 至少为 PacketLimit，避免把缓冲不足误判为历史缺失。发送失败或参数无效时返回 false。
        /// </summary>
        public bool TrySendRepairs(ReadOnlySpan<byte> payload, ushort generation, Span<byte> scratch, RepairSender send)
        {
            CheckActive();
            if (send == null || generation == 0 || scratch.Length < RealtimeFrameWire.PacketLimit ||
                !RealtimeFrameWire.TryReadRepairRange(payload, out uint first, out uint last)) return false;
            // 末步可为 uint.MaxValue，游标加一时不能绕回零。
            for (ulong step = first; step <= last; step++)
            {
                int size = committed.WriteRepair((uint)step, generation, scratch);
                bool missing = size == 0;
                if (missing) size = RealtimeFrameWire.WriteRepair(scratch, generation, (uint)step, true);
                observing = true;
                try { if (!send(scratch.Slice(0, size))) return false; }
                finally { observing = false; }
                if (missing) break;
            }
            return true;
        }

        /// <summary>发送最新提交进度。即使最后一帧丢失且没有后续帧，客户端也能据此发现缺口。</summary>
        public int WriteProgress(ushort generation, Span<byte> packet)
        {
            CheckOpen();
            return committed.WriteProgress(generation, packet);
        }

        /// <summary>sender 由宿主按连接持有。仅对有完整世界读取权限的接收方调用。</summary>
        public bool TryBeginSnapshot(SingleInFlightSnapshotSender sender, double now, out SnapshotTransfer transfer)
        {
            transfer = default;
            CheckActive();
            if (!ReadyForAdmission) return false;
            if (sender == null) throw new ArgumentNullException(nameof(sender));
            return sender.Begin(null, Step, committed.BorrowSnapshot(), now, out transfer, validateTransfer);
        }

        /// <summary>同局、权限域、帧、视图版本完全一致时共享。只允许已获完整世界读取权的接收者。</summary>
        public bool TryBeginSharedSnapshot(SingleInFlightSnapshotSender sender, string visibilityScope,
            uint version, double now, out SnapshotTransfer transfer)
        {
            transfer = default;
            CheckActive();
            if (!ReadyForAdmission) return false;
            if (sender == null) throw new ArgumentNullException(nameof(sender));
            return sender.BeginShared(match, visibilityScope, Step, version, committed.BorrowSnapshot(), now, out transfer, validateTransfer, committed.SnapshotIdentity);
        }

        public bool TryExportMetrics(IHoraiMetricsSink<RoomMetricsSnapshot> sink, int activeRooms,
            int mailboxDepth, int unsettled) =>
            committed.TryExportMetrics(sink, lifecycle, activeRooms, mailboxDepth, unsettled);

        public ulong StateHash() { CheckOpen(); return committed.StateHash(); }

        public void Freeze()
        {
            if (observing) throw new InvalidOperationException("Cannot freeze inside a synchronous callback.");
            committed.Freeze();
        }

        public void Dispose()
        {
            Freeze();
            disposed = true;
        }
    }
}
