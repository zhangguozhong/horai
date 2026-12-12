using System;
using System.IO;
using System.Security.Cryptography;

namespace Horai.Server
{
    // 宿主提供持久化 CAS。初次写入期望版本为 0，每次成功必须原子递增一次。
    // Read 返回同一版本的完整副本。写入必须同时检查宿主租约，不能异步确认落盘。
    public interface IRoomCheckpointStore
    {
        byte[] Read(string match);
        bool TryCommit(string match, long expectedRevision, byte[] image);
    }

    // 绑定本局、节点实例及任期。可用于读侧快速拒绝，不能替代写事务内的围栏。
    public interface IRoomLease
    {
        bool IsCurrent { get; }
    }

    // 房间本次打开以来的写入观测。拒绝与未知分开统计，不能由超时推断事务未提交。
    public readonly struct RoomMetricsSnapshot
    {
        public readonly long Revision, Commits, Conflicts, Unknown, Debt, PeakDebt, ExportFailures;
        public readonly bool Frozen;
        public readonly int ImageBytes, ActiveRooms, MailboxDepth, Unsettled;
        public readonly double StoreSeconds;

        internal RoomMetricsSnapshot(CommittedRoom room, RoomLifecycle life, int activeRooms, int mailboxDepth, int unsettled)
        {
            Revision = room.Revision;
            Frozen = room.NeedsReload;
            Commits = room.Commits;
            Conflicts = room.Conflicts;
            Unknown = room.Unknown;
            ImageBytes = room.ImageBytes;
            StoreSeconds = room.StoreSeconds;
            ExportFailures = room.ExportFailures;
            Debt = life.DebtSteps;
            PeakDebt = life.PeakDebtSteps;
            ActiveRooms = activeRooms;
            MailboxDepth = mailboxDepth;
            Unsettled = unsettled;
        }
    }

    // 可选强一致路径。单线程调用，规则工厂每次创建独立实例，Step 不得直接执行外部副作用。
    // 旧的 Seal 路径仍适用于由宿主自行管理事务的房间。
    public sealed class CommittedRoom : IRoomCommandHandler
    {
        private readonly IRoomLease lease;
        private readonly string match;
        private readonly IRoomCheckpointStore store;
        private readonly Func<IFixedStepRule> factory;
        private AuthoritativeRoom room = null!;
        private RealtimeFramePublisher publisher = null!;
        private byte[] state = null!;
        private byte[]? candidateState;
        private ulong? stateHash;
        private object? snapshotIdentity;
        internal object SnapshotIdentity => snapshotIdentity ??= new object();
        // 只缓存 CAS 成功发布的不可变区块。每次候选修改仍从独立的对象图开始。
        private byte[] savedRoom = null!, savedFrames = null!;
        private const uint V1 = 0x01435248u, V2 = 0x02435248u;
        private readonly byte[] header;
        private ushort[]? generations;
        // 终局由已提交的玩法快照重建，沿用原有检查点格式。失败或未知提交必须重新 Open。
        private bool finished;
        internal bool IsTerminal { get { RequireCurrent(); return finished || room.SealedStep == uint.MaxValue; } }
        internal ushort LastGeneration(int actor)
        {
            RequireCurrent();
            if ((uint)actor >= room.ActorCount) throw new ArgumentOutOfRangeException(nameof(actor));
            return generations?[actor] ?? 0;
        }

        internal bool HasPending => room.HasPending;
        internal void ResetTimeOrigin()
        {
            RequireCurrent();
            publisher.ResetTimeOrigin();
            savedFrames = publisher.ExportCheckpoint();
        }

        public long Revision { get; private set; }
        internal long Commits, Conflicts, Unknown, ExportFailures;
        internal int ImageBytes;
        internal double StoreSeconds;
        private bool exporting;

        public bool TryExportMetrics(IHoraiMetricsSink<RoomMetricsSnapshot> sink, RoomLifecycle life,
            int activeRooms, int mailboxDepth, int unsettled)
        {
            if (sink == null || life == null) throw new ArgumentNullException(sink == null ? nameof(sink) : nameof(life));
            if (activeRooms < 0 || mailboxDepth < 0 || unsettled < 0) throw new ArgumentOutOfRangeException();
            if (exporting) return false;
            exporting = true;
            try
            {
                var sample = new RoomMetricsSnapshot(this, life, activeRooms, mailboxDepth, unsettled);
                sink.Record(in sample);
                return true;
            }
            catch (Exception) { ExportFailures++; return false; }
            finally { exporting = false; }
        }

        public bool NeedsReload { get; private set; }
        public uint Step { get { RequireCurrent(); return room.SealedStep; } }
        public int SnapshotSize { get { RequireCurrent(); return state.Length; } }
        public int CommandsPerFrame { get { RequireCurrent(); return room.CommandsPerFrame; } }
        uint IRoomCommandHandler.SealedStep => Step;
        InputDisposition IRoomCommandHandler.CapacityReason(int actor) { RequireCurrent(); return room.CapacityReason(actor); }
        public RoomCommandDecision QuerySubmission(int actor, RealtimeInputRequest input)
        {
            RequireCurrent();
            return room.QuerySubmission(actor, input);
        }

        public void Freeze() => NeedsReload = true;
        public double LastSealTime { get { RequireCurrent(); return publisher.LatestSealTime; } }

        private CommittedRoom(string match, string contract, IRoomCheckpointStore store, Func<IFixedStepRule> factory, IRoomLease lease = null!)
        {
            if (string.IsNullOrEmpty(match) || string.IsNullOrEmpty(contract)) throw new ArgumentException();
            this.lease = lease;
            this.match = match;
            using (var stream = new MemoryStream())
            using (var writer = new BinaryWriter(stream))
            {
                writer.Write(match);
                writer.Write(contract);
                writer.Flush();
                header = stream.ToArray();
            }
            this.store = store ?? throw new ArgumentNullException(nameof(store));
            this.factory = factory ?? throw new ArgumentNullException(nameof(factory));
        }

        public static CommittedRoom Create(string match, string contract, IRoomCheckpointStore store,
            Func<IFixedStepRule> factory, AuthoritativeRoom initial, int retention, IRoomLease lease = null!)
        {
            if (initial.SealedStep != 0 || initial.CommandsPerFrame > RealtimeFrameWire.MaxCommands) throw new ArgumentException(nameof(initial));
            var result = new CommittedRoom(match, contract, store, factory, lease);
            result.RequireCurrent();
            var rule = factory();
            var bytes = new byte[rule.SnapshotSize];
            rule.Save(bytes);
            result.finished = rule is ITerminalRule { IsTerminal: true };
            if (result.finished && initial.HasPending) throw new InvalidOperationException("Terminal initial state with pending commands.");
            result.Persist(AuthoritativeRoom.RestoreCheckpoint(initial.ExportCheckpoint()), new RealtimeFramePublisher(retention), bytes);
            return result;
        }

        public static CommittedRoom Open(string match, string contract, IRoomCheckpointStore store, Func<IFixedStepRule> factory, IRoomLease lease = null!) =>
            OpenChecked(match, contract, contract, store, factory, lease);

        internal static CommittedRoom OpenChecked(string match, string contract, string expectedIdentity,
            IRoomCheckpointStore store, Func<IFixedStepRule> factory, IRoomLease lease)
        {
            var result = new CommittedRoom(match, contract, store, factory, lease);
            result.RequireCurrent();
            byte[] image = store.Read(match);
            if (image == null || image.Length < 32) throw new InvalidDataException();
            int length = image.Length - 32;
            using (var sha = SHA256.Create())
                if (!image.AsSpan(length).SequenceEqual(sha.ComputeHash(image, 0, length))) throw new InvalidDataException();
            using (var reader = new BinaryReader(new MemoryStream(image, 0, length, false)))
            {
                uint version = reader.ReadUInt32();
                if ((version != V1 && version != V2) || reader.ReadString() != match || reader.ReadString() != expectedIdentity)
                    throw new InvalidDataException();
                result.Revision = reader.ReadInt64();
                result.savedRoom = ReadBlock(reader);
                result.room = AuthoritativeRoom.RestoreCheckpoint(result.savedRoom);
                result.savedFrames = ReadBlock(reader);
                result.publisher = RealtimeFramePublisher.RestoreCheckpoint(result.savedFrames);
                result.state = ReadBlock(reader);
                if (version == V2)
                {
                    int actors = result.room.ActorCount;
                    if (length - reader.BaseStream.Position != sizeof(int) + (long)actors * sizeof(ushort) ||
                        reader.ReadInt32() != actors) throw new InvalidDataException();
                    var values = new ushort[actors];
                    bool bound = false;
                    for (int i = 0; i < actors; i++)
                    {
                        values[i] = reader.ReadUInt16();
                        bound |= values[i] != 0;
                    }
                    if (!bound) throw new InvalidDataException();
                    result.generations = values;
                }
                var rule = factory();
                if (result.Revision <= 0 || result.Step != result.publisher.LatestSealed ||
                    rule.SnapshotSize != result.state.Length || reader.BaseStream.Position != length) throw new InvalidDataException();
                rule.Load(result.state);
                result.finished = rule is ITerminalRule { IsTerminal: true };
                if (result.finished && result.HasPending) throw new InvalidDataException("Terminal checkpoint with pending commands.");
            }
            return result;
        }

        private static byte[] ReadBlock(BinaryReader reader)
        {
            int size = reader.ReadInt32();
            if (size < 0 || size > reader.BaseStream.Length - reader.BaseStream.Position) throw new InvalidDataException();
            return reader.ReadBytes(size);
        }

        internal bool TryBindGeneration(int actor, ushort generation, int actors)
        {
            RequireCurrent();
            if (actors != room.ActorCount) throw new InvalidDataException();
            if ((uint)actor >= actors || generation == 0 ||
                (generations != null && generation <= generations[actor])) return false;
            var candidate = generations == null ? new ushort[actors] : (ushort[])generations.Clone();
            candidate[actor] = generation;
            Persist(room, publisher, state, savedRoom, candidate);
            return true;
        }

        private void Persist(AuthoritativeRoom next, RealtimeFramePublisher frames, byte[] bytes,
            byte[]? roomBlock = null, ushort[]? nextGenerations = null)
        {
            RequireCurrent();
            long revision = checked(Revision + 1);
            roomBlock ??= next.ExportCheckpoint();
            byte[] frameBlock = ReferenceEquals(frames, publisher) ? savedFrames : frames.ExportCheckpoint();
            // 首次绑定前保留 v1。v2 追加玩家数量和每位玩家的代次，纳入同一摘要和 CAS。
            nextGenerations ??= generations;
            int extra = nextGenerations == null ? 0 : checked(sizeof(int) + nextGenerations.Length * sizeof(ushort));
            byte[] image = new byte[checked(header.Length + 56 + extra + roomBlock.Length + frameBlock.Length + bytes.Length)];
            using (var stream = new MemoryStream(image, true))
            using (var writer = new BinaryWriter(stream))
            using (var sha = SHA256.Create())
            {
                writer.Write(nextGenerations == null ? V1 : V2);
                writer.Write(header);
                writer.Write(revision);
                foreach (var block in new[] { roomBlock, frameBlock, bytes })
                {
                    writer.Write(block.Length);
                    writer.Write(block);
                }
                if (nextGenerations != null)
                {
                    writer.Write(nextGenerations.Length);
                    foreach (ushort value in nextGenerations) writer.Write(value);
                }
                writer.Flush();
                writer.Write(sha.ComputeHash(image, 0, (int)stream.Position));
                // 超时也可能已提交。此后只能重新读取，禁止用旧状态继续应答。
                NeedsReload = true;
                ImageBytes = image.Length;
                long start = System.Diagnostics.Stopwatch.GetTimestamp();
                bool accepted;
                try
                {
                    accepted = store is DeltaRoomStore delta
                        ? delta.TryCommitOwned(match, Revision, image)
                        : store.TryCommit(match, Revision, image);
                }
                catch { Unknown++; throw; }
                finally
                {
                    StoreSeconds = (System.Diagnostics.Stopwatch.GetTimestamp() - start) /
                        (double)System.Diagnostics.Stopwatch.Frequency;
                }
                if (!accepted)
                {
                    Conflicts++;
                    throw new InvalidOperationException("Lost room revision");
                }
                Commits++;
                generations = nextGenerations;
                savedRoom = roomBlock;
                savedFrames = frameBlock;
                room = next;
                publisher = frames;
                // 只有发布新快照才清除哈希。输入和代次提交沿用原快照。
                if (!ReferenceEquals(state, bytes)) { stateHash = null; snapshotIdentity = null; }
                state = bytes;
                Revision = revision;
                NeedsReload = false;
                RequireCurrent();
            }
        }

        private void RequireCurrent()
        {
            if (!NeedsReload && lease != null)
            {
                try { if (!lease.IsCurrent) Freeze(); }
                catch { Freeze(); throw; }
            }
            if (NeedsReload) throw new InvalidOperationException("Reload the committed room");
        }

        public RoomCommandDecision SubmitForTick(int actor, uint sequence, uint submitStep, uint expireStep, int action, int argument)
        {
            RequireCurrent();
            if (finished)
            {
                var prior = room.QuerySubmission(actor, new RealtimeInputRequest(sequence, submitStep, expireStep, action, argument));
                return prior.Status == RoomCommandStatus.Unknown ? new RoomCommandDecision(RoomCommandStatus.Invalid) : prior;
            }
            var before = savedRoom;
            var candidate = AuthoritativeRoom.RestoreCheckpoint(before);
            var result = candidate.SubmitForTick(actor, sequence, submitStep, expireStep, action, argument);
            var after = candidate.ExportCheckpoint();
            if (!before.AsSpan().SequenceEqual(after)) Persist(candidate, publisher, state, after);
            return result;
        }

        /// <summary>在候选副本上封帧、运行规则并保存检查点。宿主只能广播成功提交的帧。</summary>
        public ConfirmedFrame CommitNext(double serverSealTime)
        {
            RequireCurrent();
            if (finished) throw new InvalidOperationException("The rule has already ended this match.");
            var candidate = AuthoritativeRoom.RestoreCheckpoint(savedRoom);
            var frames = RealtimeFramePublisher.RestoreCheckpoint(savedFrames);
            var frame = candidate.Seal();
            var rule = factory();
            rule.Load(state);
            rule.Step(frame.Step, frame.Commands);
            // 已发布数组只在下一次提交成功后转作候选。规则可能只写部分字段，重用前清零。
            var bytes = candidateState ?? new byte[state.Length];
            if (candidateState != null) Array.Clear(bytes,0,bytes.Length);
            var prior = state;
            rule.Save(bytes);
            bool terminal = rule is ITerminalRule { IsTerminal: true };
            frames.Commit(frame, serverSealTime);
            Persist(candidate, frames, bytes);
            finished = terminal;
            candidateState = prior;
            return frame;
        }

        public RoomCommandDecision QueryCommand(int actor, uint sequence)
        {
            RequireCurrent();
            return room.QueryCommand(actor, sequence);
        }

        public ulong StateHash()
        {
            RequireCurrent();
            return stateHash ??= SavedStateHash.Compute(state);
        }

        // 仅在房间邮箱同步调用期间借用，只读切片不交给外部传输。
        internal ReadOnlySpan<byte> BorrowSnapshot() { RequireCurrent(); return state; }

        /// <summary>复制最近一次提交的玩法状态，调用方持有的字节不受后续提交复用数组的影响。</summary>
        public byte[] Snapshot() { RequireCurrent(); return (byte[])state.Clone(); }

        public int WriteProgress(ushort generation, Span<byte> packet)
        {
            RequireCurrent();
            return publisher.WriteProgress(generation, packet);
        }

        public int WriteRepair(uint step, ushort generation, Span<byte> packet)
        {
            RequireCurrent();
            return publisher.WriteRepair(step, generation, packet);
        }

        public int WriteFrame(uint step, ushort generation, ushort sequence, Span<byte> packet)
        {
            RequireCurrent();
            return publisher.WriteFrame(step, generation, sequence, packet);
        }
    }
}
