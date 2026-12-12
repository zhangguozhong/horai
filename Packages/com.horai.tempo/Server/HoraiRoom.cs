#nullable enable
using System;

namespace Horai.Server
{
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

        public static HoraiRoom Create(string match, HoraiRoomOptions options, IRoomCheckpointStore store,
            Func<IFixedStepRule> factory, IRoomLease? lease = null, Func<bool>? needsDrain = null,
            Func<bool>? tryClose = null) =>
            new HoraiRoom(match, options, store, factory, lease, needsDrain, tryClose, false);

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
                    SaveStage(RoomPhase.Closing);
                    return tryClose?.Invoke() ?? true;
                });
        }

        private void CheckOpen()
        {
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
            if (frame.Step == uint.MaxValue) lifecycle.EndSteps(pollTime);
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

        public int Poll(TimeSpan now, bool occupied)
        {
            CheckOpen();
            uint latest = committed.Step;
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
            else if (latest == uint.MaxValue && Phase != RoomPhase.Closing) lifecycle.EndSteps(now);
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

        public bool TryWriteReply(int actor, ReadOnlySpan<byte> request, bool reliable, Span<byte> reply, out int written)
        {
            written = 0;
            CheckActive();
            if ((uint)actor >= inputs.Length || inputs[actor] is not RealtimeInputConnection input) return false;
            bool running = Phase == RoomPhase.Running;
            bool terminal = Step == uint.MaxValue;
            return input.TryWriteRoomReply(request, reliable, reply, out written,
                running && !IsOverloaded && !terminal, running && IsOverloaded, terminal);
        }

        public int WriteFrame(uint step, ushort generation, ushort sequence, Span<byte> packet)
        {
            CheckOpen();
            return committed.WriteFrame(step, generation, sequence, packet);
        }

        public int WriteRepair(uint step, ushort generation, Span<byte> packet)
        {
            CheckOpen();
            return committed.WriteRepair(step, generation, packet);
        }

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

        public void Freeze() => committed.Freeze();

        public void Dispose()
        {
            disposed = true;
            Freeze();
        }
    }
}
