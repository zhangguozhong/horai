using System;
using System.Buffers.Binary;

namespace Horai
{
    public enum InputDisposition : byte
    {
        Unknown,
        Queued,
        Applied,
        Rejected,
        Expired,
        Covered,
        HistoryUnavailable,
        Capacity,
        AheadOfWindow,
        FrameCapacity = 10, ActorRateLimited, MatchCapacityExhausted,
        SequenceConflict = 13, // 同一序号对应不同请求，不携带原请求的执行帧。
        NeedsQuery = 9 // Local prediction retirement only. Never accepted on the wire.
    }

    /// <summary>对单条玩家输入的权威答复。进入执行帧只说明规则已处理，是否命中或得分要读玩法结果。</summary>
    public readonly struct InputRuling
    {
        public readonly int Actor;
        public readonly uint Sequence;
        public readonly InputDisposition Disposition;
        public readonly uint ExecutionStep;
        // 临时拒绝不代表已经执行。复用线上 4 字节帧号，解码时按裁定类型区分。
        public readonly uint RetryFromStep;

        public InputRuling(int actor, uint sequence, InputDisposition disposition, uint executionStep = 0)
        {
            Actor = actor;
            Sequence = sequence;
            Disposition = disposition;
            bool deferred = disposition is InputDisposition.FrameCapacity or InputDisposition.ActorRateLimited;
            ExecutionStep = deferred ? 0 : executionStep;
            RetryFromStep = deferred ? executionStep : 0;
        }
    }

    // Sender identity is supplied by the authenticated room connection.
    /// <summary>保留一次提交的完整原文。重试沿用原序号、提交步、失效步、动作及参数，不能改成当前帧重新发送。</summary>
    public readonly struct RealtimeInputRequest
    {
        public readonly uint Sequence;
        public readonly uint SubmitStep;
        public readonly uint ExpireStep;
        public readonly int Action;
        public readonly int Argument;

        public RealtimeInputRequest(uint sequence, uint submitStep, uint expireStep, int action, int argument)
        {
            Sequence = sequence;
            SubmitStep = submitStep;
            ExpireStep = expireStep;
            Action = action;
            Argument = argument;
        }
    }

    public static class RealtimeInputWire
    {
        public const byte Submit = 25, Query = 26, Ruling = 27;
        // 仅恢复日志时请求带原文的回执。普通 Query 的 4/20 字节载荷与回执保持不变。
        public const byte RecoveryQuery = 28, RecoveryRuling = 29;
        public const int RecoveryRulingPacketBytes = PacketHeader.ByteSize + RulingBytes + RequestBytes - 4;
        // 兼容旧调用方，此值限定请求。协商恢复回执的服务端须按 RecoveryRulingPacketBytes 预留回复空间。
        public const int MaxPacketBytes = PacketHeader.ByteSize + RequestBytes;
        public const int RulingPacketBytes = PacketHeader.ByteSize + RulingBytes;
        private const int RequestBytes = 20, QueryBytes = 4, RulingBytes = 13;

        // 玩家上报原请求序号、提交帧、有效期和操作参数；玩家身份由服务端从已鉴权的连接取得。
        public static int WriteSubmit(Span<byte> packet, ushort generation, RealtimeInputRequest request) =>
            WriteRequest(packet, generation, Submit, request);

        /// <summary>携带原始请求只读查询，便于服务端发现同号不同内容，不会重新排队。</summary>
        public static int WriteVerifiedQuery(Span<byte> packet, ushort generation, RealtimeInputRequest request) =>
            WriteRequest(packet, generation, Query, request);

        /// <summary>重启后请求可核对的历史证据。仅在双方协商恢复证据能力后使用。</summary>
        public static int WriteRecoveryQuery(Span<byte> packet, ushort generation, RealtimeInputRequest request) =>
            WriteRequest(packet, generation, RecoveryQuery, request);

        private static int WriteRequest(Span<byte> packet, ushort generation, byte kind, RealtimeInputRequest request)
        {
            Span<byte> body = WriteHeader(packet, generation, kind, RequestBytes);
            WriteInput(body, request);
            return PacketHeader.ByteSize + body.Length;
        }

        private static void WriteInput(Span<byte> body, RealtimeInputRequest request)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(body, request.Sequence);
            BinaryPrimitives.WriteUInt32LittleEndian(body.Slice(4), request.SubmitStep);
            BinaryPrimitives.WriteUInt32LittleEndian(body.Slice(8), request.ExpireStep);
            BinaryPrimitives.WriteInt32LittleEndian(body.Slice(12), request.Action);
            BinaryPrimitives.WriteInt32LittleEndian(body.Slice(16), request.Argument);
        }

        public static bool TryReadSubmit(ReadOnlySpan<byte> payload, out RealtimeInputRequest request)
        {
            request = default;
            if (payload.Length != RequestBytes)
                return false;
            uint sequence = BinaryPrimitives.ReadUInt32LittleEndian(payload);
            if (sequence == 0)
                return false;
            request = new RealtimeInputRequest(sequence, BinaryPrimitives.ReadUInt32LittleEndian(payload.Slice(4)),
                BinaryPrimitives.ReadUInt32LittleEndian(payload.Slice(8)), BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(12)),
                BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(16)));
            return true;
        }

        public static int WriteQuery(Span<byte> packet, ushort generation, uint sequence)
        {
            Span<byte> body = WriteHeader(packet, generation, Query, QueryBytes);
            BinaryPrimitives.WriteUInt32LittleEndian(body, sequence);
            return PacketHeader.ByteSize + body.Length;
        }

        public static bool TryReadQuery(ReadOnlySpan<byte> payload, out uint sequence)
        {
            sequence = payload.Length == QueryBytes ? BinaryPrimitives.ReadUInt32LittleEndian(payload) : 0;
            return sequence != 0;
        }

        // 把服务端对指定玩家、指定序号的裁定写回客户端。只有带明确执行帧的相应裁定才能用于定位重演。
        public static int WriteRuling(Span<byte> packet, ushort generation, InputRuling ruling)
        {
            if (!IsValid(ruling))
                throw new ArgumentException("Invalid authority ruling.", nameof(ruling));
            Span<byte> body = WriteHeader(packet, generation, Ruling, RulingBytes);
            BinaryPrimitives.WriteInt32LittleEndian(body, ruling.Actor);
            BinaryPrimitives.WriteUInt32LittleEndian(body.Slice(4), ruling.Sequence);
            BinaryPrimitives.WriteUInt32LittleEndian(body.Slice(8), ruling.ExecutionStep | ruling.RetryFromStep);
            body[12] = (byte)ruling.Disposition;
            return PacketHeader.ByteSize + body.Length;
        }

        public static bool TryReadRuling(ReadOnlySpan<byte> payload, out InputRuling ruling)
        {
            ruling = default;
            if (payload.Length != RulingBytes)
                return false;
            ruling = new InputRuling(BinaryPrimitives.ReadInt32LittleEndian(payload),
                BinaryPrimitives.ReadUInt32LittleEndian(payload.Slice(4)), (InputDisposition)payload[12],
                BinaryPrimitives.ReadUInt32LittleEndian(payload.Slice(8)));
            return IsValid(ruling);
        }

        // 复用裁定头部的玩家号，将完整请求附在裁定之后，共享同一个序号。
        /// <summary>回传裁定及原请求字段，恢复端可核对载荷后再结束等待。回复缓冲区要按恢复包大小预留。</summary>
        public static int WriteRecoveryRuling(Span<byte> packet, ushort generation, InputRuling ruling, RealtimeInputRequest original)
        {
            if (ruling.Sequence != original.Sequence || !IsValid(ruling))
                throw new ArgumentException("Invalid recovery ruling.", nameof(ruling));
            Span<byte> body = WriteHeader(packet, generation, RecoveryRuling, RecoveryRulingPacketBytes - PacketHeader.ByteSize);
            BinaryPrimitives.WriteInt32LittleEndian(body, ruling.Actor);
            BinaryPrimitives.WriteUInt32LittleEndian(body.Slice(4), ruling.ExecutionStep | ruling.RetryFromStep);
            body[8] = (byte)ruling.Disposition;
            WriteInput(body.Slice(9), original);
            return RecoveryRulingPacketBytes;
        }

        public static bool TryReadRecoveryRuling(ReadOnlySpan<byte> body, out InputRuling ruling, out RealtimeInputRequest original)
        {
            ruling = default;
            original = default;
            if (body.Length != RecoveryRulingPacketBytes - PacketHeader.ByteSize || !TryReadSubmit(body.Slice(9), out original))
                return false;
            ruling = new InputRuling(BinaryPrimitives.ReadInt32LittleEndian(body), original.Sequence,
                (InputDisposition)body[8], BinaryPrimitives.ReadUInt32LittleEndian(body.Slice(4)));
            return IsValid(ruling);
        }

        internal static bool IsValid(InputRuling ruling) =>
            ruling.Actor >= 0 && ruling.Sequence != 0 && (ruling.Disposition switch
            {
                InputDisposition.FrameCapacity or InputDisposition.ActorRateLimited => ruling.RetryFromStep > 0,
                InputDisposition.MatchCapacityExhausted or InputDisposition.SequenceConflict => ruling.ExecutionStep == 0,
                InputDisposition.Queued or InputDisposition.Applied or InputDisposition.Covered => ruling.ExecutionStep != 0,
                InputDisposition.Unknown or InputDisposition.Rejected or InputDisposition.Expired or InputDisposition.HistoryUnavailable
                    or InputDisposition.Capacity or InputDisposition.AheadOfWindow => ruling.ExecutionStep == 0,
                _ => false
            });

        private static Span<byte> WriteHeader(Span<byte> packet, ushort generation, byte kind, ushort payloadBytes)
        {
            Span<byte> body = packet.Slice(PacketHeader.ByteSize, payloadBytes);
            new PacketHeader(1, PacketFlags.ReliableOrdered, kind, generation, 0, payloadBytes).Write(packet);
            return body;
        }
    }
}
