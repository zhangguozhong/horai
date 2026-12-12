using Horai;
using System;
using System.Collections.Generic;

namespace Horai.Server
{
    public enum RoomCommandStatus : byte
    {
        Unknown,
        Queued,
        Applied,
        Expired,
        Invalid,
        AheadOfWindow,
        Capacity,
        Conflict,
        HistoryUnavailable,
    }

    public readonly struct RoomCommandDecision
    {
        public RoomCommandStatus Status { get; }
        public uint ExecutionStep { get; }
        public bool IsNewAdmission { get; }

        internal RoomCommandDecision(RoomCommandStatus status, uint executionStep = 0, bool isNewAdmission = false)
        {
            Status = status;
            ExecutionStep = executionStep;
            IsNewAdmission = isNewAdmission;
        }
    }

    // 网络入口对排序房间和强一致房间使用同一份裁定协议。
    public interface IRoomCommandHandler
    {
        int CommandsPerFrame { get; }
        uint SealedStep { get; }
        RoomCommandDecision SubmitForTick(int actor, uint sequence, uint submitStep, uint expireStep, int action, int argument);
        RoomCommandDecision QuerySubmission(int actor, RealtimeInputRequest input);
        RoomCommandDecision QueryCommand(int actor, uint sequence);
        InputDisposition CapacityReason(int actor);
    }

    // In-memory, single-writer sequencer. Submission order is the same-step order.
    public sealed partial class AuthoritativeRoom : IRoomCommandHandler
    {
        /// <summary>按每个玩家的请求序号计算窗口。即使同一帧提交多条命令，每个不同的序号也各占一个位置。</summary>
        public const int DeduplicationWindow = 4096;
        private const int BitmapWords = DeduplicationWindow / 64 + 1;

        private readonly int actorCount;
        private readonly int commandsPerActorPerStep;
        private readonly int maxLeadSteps;
        private readonly int[] actorCommands;
        private readonly uint[] highestSequence;
        private readonly ulong[][] dedupBits;
        // Slot keys are bounded by the sequence deduplication window. Legacy callers
        // that need only a bool do not allocate receipt history.
        private readonly Dictionary<uint, CommandRecord>[] tracked;
        private readonly OrderedCommand[] pending;
        private int count;
        internal int ActorCount => actorCount;
        internal bool HasPending => count != 0;
        // 只统计本局实际接纳的新命令。封帧会清空单帧计数，不能重置单局配额。
        private readonly int matchCommandLimit;
        public int AdmittedCommands { get; private set; }

        public uint SealedStep { get; private set; }
        public int CommandsPerFrame => pending.Length;
        InputDisposition IRoomCommandHandler.CapacityReason(int actor) => CapacityReason(actor);
        RoomCommandDecision IRoomCommandHandler.QuerySubmission(int actor, RealtimeInputRequest input) => QuerySubmission(actor, input);
        internal InputDisposition CapacityReason(int actor)
        {
            if (AdmittedCommands >= matchCommandLimit || SealedStep >= uint.MaxValue - 1)
                return InputDisposition.MatchCapacityExhausted;
            return count == pending.Length ? InputDisposition.FrameCapacity : InputDisposition.ActorRateLimited;
        }

        public int MaxLeadSteps => maxLeadSteps;

        public AuthoritativeRoom(int actorCount, HoraiOptions options, int matchCommandLimit = int.MaxValue,
            int commandsPerActorPerStep = int.MaxValue, int maxLeadSteps = 0)
            : this(actorCount, options?.CommandsPerFrame ?? throw new ArgumentNullException(nameof(options)),
                matchCommandLimit, commandsPerActorPerStep, maxLeadSteps) { }

        public AuthoritativeRoom(int actorCount, int commandsPerStep, int matchCommandLimit = int.MaxValue,
            int commandsPerActorPerStep = int.MaxValue, int maxLeadSteps = 0)
        {
            if (actorCount < 1)
                throw new ArgumentOutOfRangeException(nameof(actorCount));
            if (commandsPerStep < 1)
                throw new ArgumentOutOfRangeException(nameof(commandsPerStep));
            if (matchCommandLimit < 1)
                throw new ArgumentOutOfRangeException(nameof(matchCommandLimit));
            if (commandsPerActorPerStep < 1)
                throw new ArgumentOutOfRangeException(nameof(commandsPerActorPerStep));
            if (maxLeadSteps < 0)
                throw new ArgumentOutOfRangeException(nameof(maxLeadSteps));

            this.actorCount = actorCount;
            this.matchCommandLimit = matchCommandLimit;
            this.commandsPerActorPerStep = commandsPerActorPerStep;
            this.maxLeadSteps = maxLeadSteps;
            actorCommands = new int[actorCount];
            highestSequence = new uint[actorCount];
            dedupBits = new ulong[actorCount][];
            tracked = new Dictionary<uint, CommandRecord>[actorCount];
            for (int i = 0; i < actorCount; i++)
                dedupBits[i] = new ulong[BitmapWords];
            pending = new OrderedCommand[commandsPerStep];
        }

        public bool TrySubmit(int actor, uint sequence, uint expireStep, int action, int argument)
        {
            if (!ValidActor(actor) || sequence == 0 ||
                expireStep <= SealedStep || AdmittedCommands >= matchCommandLimit || count == pending.Length || actorCommands[actor] >= commandsPerActorPerStep ||
                SequenceUnavailable(actor, sequence))
                return false;

            RecordSequence(actor, sequence);
            Enqueue(actor, sequence, action, argument);
            return true;
        }

        // The client-supplied step is only an admission check. The caller supplies the authenticated actor.
        public bool TrySubmitForTick(int actor, uint sequence, uint submitStep, uint expireStep, int action, int argument) =>
            SubmitForTick(actor, sequence, submitStep, expireStep, action, argument).IsNewAdmission;

        // 先按玩家与序号查询旧裁定，再检查参数、有效期和容量。超前输入只享有接收容差，通过后进入下一待封帧，不按客户端指定的未来帧排队。
        public RoomCommandDecision SubmitForTick(int actor, uint sequence, uint submitStep, uint expireStep,
            int action, int argument)
        {
            var prior = QuerySubmission(actor, new RealtimeInputRequest(sequence, submitStep, expireStep, action, argument));
            if (prior.Status != RoomCommandStatus.Unknown)
                return prior;
            if (submitStep == 0 || expireStep < submitStep)
                return new RoomCommandDecision(RoomCommandStatus.Invalid);

            ulong nextStep = (ulong)SealedStep + 1;
            if (nextStep > expireStep)
            {
                var expiration = new RoomCommandDecision(RoomCommandStatus.Expired);
                StoreRecord(actor, new CommandRecord(sequence, submitStep, expireStep, action, argument, expiration));
                RecordSequence(actor, sequence);
                return expiration;
            }
            // 允许客户端的帧估计稍微领先。通过这道检查不会预约未来帧，实际执行步由封帧决定。
            if (submitStep > nextStep + (uint)maxLeadSteps)
                return new RoomCommandDecision(RoomCommandStatus.AheadOfWindow);
            if (AdmittedCommands >= matchCommandLimit || count == pending.Length || actorCommands[actor] >= commandsPerActorPerStep)
                return new RoomCommandDecision(RoomCommandStatus.Capacity);

            var admission = new RoomCommandDecision(RoomCommandStatus.Queued, (uint)nextStep);
            StoreRecord(actor, new CommandRecord(sequence, submitStep, expireStep, action, argument, admission));
            RecordSequence(actor, sequence);
            Enqueue(actor, sequence, action, argument);
            return new RoomCommandDecision(admission.Status, admission.ExecutionStep, isNewAdmission: true);
        }

        // 停止接收新输入后，重发仍须核对原始内容。仅按序号查询时直接返回原裁定。
        internal RoomCommandDecision QuerySubmission(int actor, RealtimeInputRequest input) =>
            QueryCommand(actor, input.Sequence, input);

        public RoomCommandDecision QueryCommand(int actor, uint sequence) => QueryCommand(actor, sequence, null);

        private RoomCommandDecision QueryCommand(int actor, uint sequence, RealtimeInputRequest? input)
        {
            if (!ValidActor(actor) || sequence == 0)
                return new RoomCommandDecision(RoomCommandStatus.Invalid);
            if (TryGetRecord(actor, sequence, out var record))
                return input is RealtimeInputRequest request &&
                    !record.Matches(request.SubmitStep, request.ExpireStep, request.Action, request.Argument)
                    ? new RoomCommandDecision(RoomCommandStatus.Conflict) : record.Decision;
            return new RoomCommandDecision(SequenceUnavailable(actor, sequence)
                ? RoomCommandStatus.HistoryUnavailable : RoomCommandStatus.Unknown);
        }

        // The final frame stays available for repair and command queries until the room is released.
        /// <summary>尝试封出下一帧。单局帧号用尽时返回 false，宿主应结束推进，避免从零重新编号。</summary>
        public bool TrySeal(out ConfirmedFrame frame)
        {
            if (SealedStep == uint.MaxValue)
            {
                frame = default;
                return false;
            }
            frame = Seal();
            return true;
        }

        // 关闭当前输入批次，把命令顺序固定在确认帧中，并更新每条已跟踪请求的裁定。没有操作也可封出一帧，让冷却等规则继续推进。
        public ConfirmedFrame Seal()
        {
            uint step = checked(SealedStep + 1);
            var frame = new ConfirmedFrame(step, pending.AsSpan(0, count));
            Commit(step);
            return frame;
        }

        // 返回有效命令数，帧号见 SealedStep。缓冲区由调用者持有，容量不足时保留整批输入供重试。
        public int SealInto(Span<OrderedCommand> destination)
        {
            uint step = checked(SealedStep + 1);
            int written = count;
            pending.AsSpan(0, written).CopyTo(destination);
            Commit(step);
            return written;
        }

        // 这里的执行记录说明输入已进入确认帧。技能是否成功由规则判定，奖励是否入账还需看结算结果。
        private void Commit(uint step)
        {
            for (int i = 0; i < count; i++)
            {
                OrderedCommand command = pending[i];
                if (TryGetRecord(command.Actor, command.Sequence, out var record))
                {
                    record.Decision = new RoomCommandDecision(RoomCommandStatus.Applied, step);
                    tracked[command.Actor][Slot(command.Sequence)] = record;
                }
            }
            count = 0;
            Array.Clear(actorCommands, 0, actorCommands.Length);
            SealedStep = step;
        }

        private bool ValidActor(int actor) => (uint)actor < (uint)actorCount;

        // 房间按接纳顺序组装命令。同帧操作发生冲突时，各端必须使用同一份有序列表。
        private void Enqueue(int actor, uint sequence, int action, int argument)
        {
            AdmittedCommands++;
            actorCommands[actor]++;
            pending[count++] = new OrderedCommand(actor, sequence, action, argument);
        }

        private static uint Slot(uint sequence) => sequence % DeduplicationWindow;

        private void StoreRecord(int actor, CommandRecord record)
        {
            if (tracked[actor] == null)
                tracked[actor] = new Dictionary<uint, CommandRecord>();
            tracked[actor][Slot(record.Sequence)] = record;
        }

        private bool TryGetRecord(int actor, uint sequence, out CommandRecord record)
        {
            record = default;
            var records = tracked[actor];
            return (ulong)sequence + DeduplicationWindow > highestSequence[actor] &&
                records != null && records.TryGetValue(Slot(sequence), out record) &&
                record.Sequence == sequence;
        }

        private bool SequenceUnavailable(int actor, uint sequence)
        {
            uint highest = highestSequence[actor];
            if (sequence > highest)
                return false;
            return highest - sequence >= DeduplicationWindow ||
                (dedupBits[actor][(int)((sequence >> 6) % BitmapWords)] & (1UL << (int)(sequence & 63))) != 0;
        }

        private struct CommandRecord
        {
            public readonly uint Sequence;
            public readonly uint submitStep;
            public readonly uint expireStep;
            public readonly int action;
            public readonly int argument;
            public RoomCommandDecision Decision;

            public CommandRecord(uint sequence, uint submitStep, uint expireStep, int action, int argument,
                RoomCommandDecision decision)
            {
                Sequence = sequence;
                this.submitStep = submitStep;
                this.expireStep = expireStep;
                this.action = action;
                this.argument = argument;
                Decision = decision;
            }

            public bool Matches(uint submitStep, uint expireStep, int action, int argument) =>
                this.submitStep == submitStep && this.expireStep == expireStep &&
                this.action == action && this.argument == argument;
        }

        private void RecordSequence(int actor, uint sequence)
        {
            ulong[] bits = dedupBits[actor];
            uint highest = highestSequence[actor];
            if (highest == 0)
            {
                highestSequence[actor] = sequence;
                bits[(int)((sequence >> 6) % BitmapWords)] = 1UL << (int)(sequence & 63);
                return;
            }

            if (sequence <= highest)
            {
                int wordIndex = (int)((sequence >> 6) % BitmapWords);
                bits[wordIndex] |= 1UL << (int)(sequence & 63);
                return;
            }

            uint oldWord = highest >> 6;
            uint newWord = sequence >> 6;
            uint wordDelta = newWord - oldWord;
            if (wordDelta >= BitmapWords)
                Array.Clear(bits, 0, BitmapWords);
            else
            {
                for (uint w = 1; w <= wordDelta; w++)
                    bits[(int)((oldWord + w) % BitmapWords)] = 0;
            }

            highestSequence[actor] = sequence;
            bits[(int)(newWord % BitmapWords)] |= 1UL << (int)(sequence & 63);
        }
    }
}
