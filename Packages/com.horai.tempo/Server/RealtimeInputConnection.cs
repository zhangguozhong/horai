using System;
using Horai;

namespace Horai.Server
{
    // The room owner keeps this binding for the authenticated player across socket changes.
    public sealed class RealtimeInputConnection
    {
        private readonly IRoomCommandHandler room;
        private readonly int actor;
        private readonly bool detailedRetryReasons;
        private ushort generation;
        private readonly bool extended;
        private readonly bool sequenceConflicts;
        private readonly bool verifiedQueries, recoveryEvidence;
        // 只接受双方已协商的契约，旧 bool 构造函数仍发送原 Capacity。
        public RealtimeInputConnection(IRoomCommandHandler room, int actor, ushort generation, SessionContract contract)
            : this(room, actor, generation, (contract.Features & SessionContract.CapacityReasons) != 0)
        {
            if (contract.Protocol != 1 || contract.CommandsPerFrame != room.CommandsPerFrame ||
                (room is CommittedRoom committed && committed.SnapshotSize != contract.SnapshotBytes))
                throw new ArgumentException("Room capacity mismatch.", nameof(contract));
            extended = detailedRetryReasons;
            verifiedQueries = (contract.Features & SessionContract.VerifiedQueries) != 0;
            recoveryEvidence = verifiedQueries && (contract.Features & SessionContract.RecoveryEvidence) != 0;
            sequenceConflicts = verifiedQueries || (contract.Features & SessionContract.SequenceConflicts) != 0;
        }

        public RealtimeInputConnection(IRoomCommandHandler room, int actor, ushort generation)
            : this(room, actor, generation, detailedRetryReasons: false) { }

        // Enable only when the peer supports the additional disposition values.
        public RealtimeInputConnection(IRoomCommandHandler room, int actor, ushort generation, bool detailedRetryReasons)
        {
            this.detailedRetryReasons = detailedRetryReasons;
            this.room = room ?? throw new ArgumentNullException(nameof(room));
            if (actor < 0)
                throw new ArgumentOutOfRangeException(nameof(actor));
            if (generation == 0)
                throw new ArgumentOutOfRangeException(nameof(generation));
            this.actor = actor;
            this.generation = generation;
        }

        /// <summary>只接受更大的连接代次，避免迟到的绑定请求把玩家切回旧连接。</summary>
        public bool RebindGeneration(ushort nextGeneration)
        {
            if (nextGeneration <= generation)
                return false;
            generation = nextGeneration;
            return true;
        }

        // 把请求绑定到这个连接已经认证的玩家和代次，再调用房间提交或查询。回复复用调用方给的内存。
        public bool TryWriteReply(ReadOnlySpan<byte> request, bool reliable, Span<byte> reply,
            out int written, bool acceptingNewInputs = true) =>
            TryWriteRoomReply(request, reliable, reply, out written, acceptingNewInputs, false, false);

        internal bool TryWriteRoomReply(ReadOnlySpan<byte> request, bool reliable, Span<byte> reply,
            out int written, bool acceptingNewInputs, bool overloaded, bool terminal)
        {
            written = 0;
            if (!reliable || reply.Length < RealtimeInputWire.RulingPacketBytes ||
                !PacketHeader.TryRead(request, 1, out var header) ||
                header.ConnectionGeneration != generation || header.Flags != PacketFlags.ReliableOrdered)
                return false;

            var payload = request.Slice(PacketHeader.ByteSize);
            RoomCommandDecision decision;
            uint sequence;
            bool submit = header.MessageType == RealtimeInputWire.Submit;
            // 恢复查询携带原始输入以核对请求内容。查询只读取已有裁定，不能把缺失记录当成一次新提交。
            bool recovery = header.MessageType == RealtimeInputWire.RecoveryQuery;
            if (recovery && (!recoveryEvidence || reply.Length < RealtimeInputWire.RecoveryRulingPacketBytes))
                return false;
            RealtimeInputRequest input = default;
            if ((submit || recovery || (verifiedQueries && header.MessageType == RealtimeInputWire.Query)) &&
                RealtimeInputWire.TryReadSubmit(payload, out input))
            {
                sequence = input.Sequence;
                decision = submit && acceptingNewInputs
                    ? room.SubmitForTick(actor, sequence, input.SubmitStep, input.ExpireStep, input.Action, input.Argument)
                    : room.QuerySubmission(actor, input);
            }
            else if (header.MessageType == RealtimeInputWire.Query && RealtimeInputWire.TryReadQuery(payload, out sequence))
                decision = room.QueryCommand(actor, sequence);
            else
                return false;

            var disposition = decision.Status switch
            {
                // 旧端收到未知会自动查询原序号，故明确拒绝本次冲突提交。
                RoomCommandStatus.Conflict => sequenceConflicts ? InputDisposition.SequenceConflict : InputDisposition.Rejected,
                RoomCommandStatus.Queued => InputDisposition.Queued,
                RoomCommandStatus.Applied => InputDisposition.Applied,
                RoomCommandStatus.Expired => InputDisposition.Expired,
                RoomCommandStatus.Invalid => InputDisposition.Rejected,
                RoomCommandStatus.HistoryUnavailable => InputDisposition.HistoryUnavailable,
                RoomCommandStatus.Capacity when extended => room.CapacityReason(actor),
                RoomCommandStatus.Capacity when detailedRetryReasons => InputDisposition.Capacity,
                RoomCommandStatus.AheadOfWindow when detailedRetryReasons => InputDisposition.AheadOfWindow,
                // 只对明确尚未接纳的提交授权重试。冲突、旧记录与查询保留原裁定。
                RoomCommandStatus.Unknown when submit && terminal => InputDisposition.Rejected,
                RoomCommandStatus.Unknown when submit && overloaded && extended => InputDisposition.Capacity,
                _ => InputDisposition.Unknown
            };
            uint step = disposition == InputDisposition.Queued || disposition == InputDisposition.Applied
                ? decision.ExecutionStep : 0;
            if (disposition is InputDisposition.ActorRateLimited or InputDisposition.FrameCapacity)
                step = checked(room.SealedStep + 2);
            var ruling = new InputRuling(actor, sequence, disposition, step);
            written = recovery ? RealtimeInputWire.WriteRecoveryRuling(reply, generation, ruling, input)
                : RealtimeInputWire.WriteRuling(reply, generation, ruling);
            return true;
        }
    }
}
