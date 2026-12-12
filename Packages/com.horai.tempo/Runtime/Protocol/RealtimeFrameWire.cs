using System;
using System.Buffers.Binary;

namespace Horai
{
    public static class RealtimeFrameWire
    {
        public const byte Frame = 20, Progress = 21, Repair = 22, RepairUnavailable = 24;
        public const int PacketLimit = 1100;
        public const int MaxRepairBatchSteps = 32;
        private const int CommandBytes = 16;
        // 帧号占用四字节，剩余空间才能放定长命令。这里算出的是编码上限，协商的每步容量还可以更小。
        public const int MaxCommands = (PacketLimit - PacketHeader.ByteSize - sizeof(uint)) / CommandBytes;

        // 同一确认帧携带逻辑帧号及本帧的有序命令。传输序号另有用途，丢包和换代时两种序号不能互换。
        public static int WriteFrame(Span<byte> packet, ushort generation, ushort transportSequence,
            bool reliable, uint step, ReadOnlySpan<OrderedCommand> commands)
        {
            if (step == 0 || commands.Length > MaxCommands)
                throw new ArgumentOutOfRangeException(nameof(commands));
            int payloadBytes = 4 + commands.Length * CommandBytes;
            Span<byte> payload = packet.Slice(PacketHeader.ByteSize, payloadBytes);
            new PacketHeader(1, reliable ? PacketFlags.ReliableOrdered : PacketFlags.UnreliableSequenced,
                Frame, generation, reliable ? (ushort)0 : transportSequence, (ushort)payloadBytes).Write(packet);
            BinaryPrimitives.WriteUInt32LittleEndian(payload, step);
            int offset = 4;
            foreach (var command in commands)
            {
                Span<byte> wire = payload.Slice(offset, CommandBytes);
                BinaryPrimitives.WriteInt32LittleEndian(wire, command.Actor);
                BinaryPrimitives.WriteUInt32LittleEndian(wire.Slice(4), command.Sequence);
                BinaryPrimitives.WriteInt32LittleEndian(wire.Slice(8), command.Action);
                BinaryPrimitives.WriteInt32LittleEndian(wire.Slice(12), command.Argument);
                offset += CommandBytes;
            }
            return PacketHeader.ByteSize + payloadBytes;
        }

        public static bool TryReadFrame(ReadOnlySpan<byte> payload, Span<OrderedCommand> commands, out uint step, out int count)
        {
            step = 0;
            count = 0;
            if (payload.Length < 4 || (payload.Length - 4) % CommandBytes != 0)
                return false;
            count = (payload.Length - 4) / CommandBytes;
            if (count > commands.Length || count > MaxCommands)
                return false;
            step = BinaryPrimitives.ReadUInt32LittleEndian(payload);
            if (step == 0)
                return false;
            for (int i = 0; i < count; i++)
            {
                ReadOnlySpan<byte> wire = payload.Slice(4 + i * CommandBytes, CommandBytes);
                commands[i] = new OrderedCommand(BinaryPrimitives.ReadInt32LittleEndian(wire),
                    BinaryPrimitives.ReadUInt32LittleEndian(wire.Slice(4)), BinaryPrimitives.ReadInt32LittleEndian(wire.Slice(8)),
                    BinaryPrimitives.ReadInt32LittleEndian(wire.Slice(12)));
            }
            return true;
        }

        /// <summary>用可靠进度公布最新封帧位置和封帧时间。即使后续没有新帧，接收端也能发现末帧丢失。</summary>
        public static int WriteProgress(Span<byte> packet, ushort generation, uint step, double serverSealTime)
        {
            Span<byte> payload = packet.Slice(PacketHeader.ByteSize, 12);
            new PacketHeader(1, PacketFlags.ReliableOrdered, Progress, generation, 0, 12).Write(packet);
            BinaryPrimitives.WriteUInt32LittleEndian(payload, step);
            BinaryPrimitives.WriteInt64LittleEndian(payload.Slice(4), BitConverter.DoubleToInt64Bits(serverSealTime));
            return PacketHeader.ByteSize + payload.Length;
        }

        public static bool TryReadProgress(ReadOnlySpan<byte> payload, out uint step, out double serverSealTime)
        {
            step = 0;
            serverSealTime = 0;
            if (payload.Length != 12)
                return false;
            step = BinaryPrimitives.ReadUInt32LittleEndian(payload);
            serverSealTime = BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(payload.Slice(4)));
            return step != 0 && !double.IsNaN(serverSealTime) && !double.IsInfinity(serverSealTime);
        }

        public static int WriteRepair(Span<byte> packet, ushort generation, uint step, bool unavailable = false)
        {
            new PacketHeader(1, PacketFlags.ReliableOrdered, unavailable ? RepairUnavailable : Repair, generation, 0, 4).Write(packet);
            BinaryPrimitives.WriteUInt32LittleEndian(packet.Slice(PacketHeader.ByteSize, 4), step);
            return PacketHeader.ByteSize + 4;
        }

        public static bool TryReadRepair(ReadOnlySpan<byte> payload, out uint step)
        {
            step = payload.Length == 4 ? BinaryPrimitives.ReadUInt32LittleEndian(payload) : 0;
            return step != 0;
        }

        // 补帧请求指定首尾逻辑帧。区间必须满足协议长度上限，不能从本局末帧跨回零。
        /// <summary>请求两端都包含的连续步号范围。每次最多 32 步，只有一步时复用单步格式。</summary>
        public static int WriteRepairRange(Span<byte> packet, ushort generation, uint fromStep, uint toStep)
        {
            if (fromStep == 0 || toStep < fromStep || toStep - fromStep >= MaxRepairBatchSteps)
                throw new ArgumentOutOfRangeException(nameof(toStep));
            if (fromStep == toStep)
                return WriteRepair(packet, generation, fromStep);

            new PacketHeader(1, PacketFlags.ReliableOrdered, Repair, generation, 0, 8).Write(packet);
            Span<byte> payload = packet.Slice(PacketHeader.ByteSize, 8);
            BinaryPrimitives.WriteUInt32LittleEndian(payload, fromStep);
            BinaryPrimitives.WriteUInt32LittleEndian(payload.Slice(4), toStep);
            return PacketHeader.ByteSize + 8;
        }

        /// <summary>同时接受单步和区间两种载荷。遍历到最大帧号时使用更宽的循环变量，避免回绕。</summary>
        public static bool TryReadRepairRange(ReadOnlySpan<byte> payload, out uint fromStep, out uint toStep)
        {
            if (payload.Length == 4)
            {
                fromStep = toStep = BinaryPrimitives.ReadUInt32LittleEndian(payload);
                return fromStep != 0;
            }
            if (payload.Length == 8)
            {
                fromStep = BinaryPrimitives.ReadUInt32LittleEndian(payload);
                toStep = BinaryPrimitives.ReadUInt32LittleEndian(payload.Slice(4));
                return fromStep != 0 && toStep >= fromStep && toStep - fromStep < MaxRepairBatchSteps;
            }
            fromStep = toStep = 0;
            return false;
        }
    }
}
