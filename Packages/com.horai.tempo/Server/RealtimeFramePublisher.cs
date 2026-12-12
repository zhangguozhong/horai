using Horai;
using System;
using System.Buffers.Binary;
using System.IO;
using System.Security.Cryptography;

namespace Horai.Server
{
    // Keep sealed immutable frames for reliable repair. Call from the room's serial commit loop.
    public sealed class RealtimeFramePublisher
    {
        private struct RetainedFrame
        {
            public ConfirmedFrame Immutable;
            public uint Step;
            public OrderedCommand[] Buffer;
            public int Count;
            public ReadOnlySpan<OrderedCommand> Commands =>
                Immutable.Step != 0 ? Immutable.Commands : Buffer.AsSpan(0, Count);
        }

        private readonly RetainedFrame[] retained;
        private ushort sequence;

        public uint LatestSealed { get; private set; }
        public double LatestSealTime { get; private set; }

        // 接管后旧进程的单调时钟已失效。保留帧号和补帧历史，时间从新进程重新计量。
        internal void ResetTimeOrigin() => LatestSealTime = 0;

        public RealtimeFramePublisher(int retention)
        {
            if (retention < 1) throw new ArgumentOutOfRangeException(nameof(retention));
            retained = new RetainedFrame[retention];
        }

        public void Commit(ConfirmedFrame frame, double serverSealTime) =>
            CommitCore(frame.Step, frame.Commands, frame, serverSealTime);

        public void Commit(uint step, ReadOnlySpan<OrderedCommand> commands, double serverSealTime) =>
            CommitCore(step, commands, default, serverSealTime);

        public int Seal(ConfirmedFrame frame, double serverSealTime, ushort generation, Span<byte> packet) =>
            SealCore(frame.Step, frame.Commands, frame, serverSealTime, generation, packet);

        public int Seal(uint step, ReadOnlySpan<OrderedCommand> commands, double serverSealTime,
            ushort generation, Span<byte> packet) =>
            SealCore(step, commands, default, serverSealTime, generation, packet);

        private int SealCore(uint step, ReadOnlySpan<OrderedCommand> commands, ConfirmedFrame immutable,
            double serverSealTime, ushort generation, Span<byte> packet)
        {
            // 兼容单连接接口。写包失败时不能推进帧号或淘汰补帧槽。
            ushort next = unchecked((ushort)(sequence + 1));
            Validate(step, commands, serverSealTime);
            int length = RealtimeFrameWire.WriteFrame(packet, generation, next, false, step, commands);
            Retain(step, commands, immutable, serverSealTime);
            sequence = next;
            return length;
        }

        private void CommitCore(uint step, ReadOnlySpan<OrderedCommand> commands, ConfirmedFrame immutable,
            double serverSealTime)
        {
            Validate(step, commands, serverSealTime);
            Retain(step, commands, immutable, serverSealTime);
        }

        private void Validate(uint step, ReadOnlySpan<OrderedCommand> commands, double serverSealTime)
        {
            if (step == 0 || step != (ulong)LatestSealed + 1 ||
                double.IsNaN(serverSealTime) || double.IsInfinity(serverSealTime) || serverSealTime < LatestSealTime)
                throw new ArgumentException("Frames must publish in their committed order.", nameof(step));
            if (commands.Length > RealtimeFrameWire.MaxCommands)
                throw new ArgumentOutOfRangeException(nameof(commands));
        }

        private void Retain(uint step, ReadOnlySpan<OrderedCommand> commands, ConfirmedFrame immutable,
            double serverSealTime)
        {
            ref var slot = ref retained[Slot(step)];
            // 可变命令区由调用者复用，槽仅在超过历史峰值时扩容。
            if (immutable.Step == 0)
            {
                if (commands.Length > slot.Buffer.AsSpan().Length)
                    slot.Buffer = new OrderedCommand[commands.Length];
                commands.CopyTo(slot.Buffer);
            }
            slot.Immutable = immutable;
            slot.Step = step;
            slot.Count = commands.Length;
            LatestSealed = step;
            LatestSealTime = serverSealTime;
        }

        // 序号属于接收方连接。重复发送和补帧都不改变发布器状态。
        public int WriteFrame(uint step, ushort generation, ushort sequence, Span<byte> packet) =>
            WriteRetained(step, generation, sequence, false, packet);

        public int WriteProgress(ushort generation, Span<byte> packet) =>
            RealtimeFrameWire.WriteProgress(packet, generation, LatestSealed, LatestSealTime);

        // 只有保留窗口里仍对应原帧号的槽才能用于补发；历史已经淘汰时要明确告知客户端。
        public int WriteRepair(uint step, ushort generation, Span<byte> packet) =>
            WriteRetained(step, generation, 0, true, packet);

        // 环形槽位会被后来的帧覆盖。必须同时核对帧号，避免把新帧当成旧帧的补包发出。
        private int WriteRetained(uint step, ushort generation, ushort transportSequence, bool reliable,
            Span<byte> packet)
        {
            if (step == 0)
                return 0;
            ref var frame = ref retained[Slot(step)];
            return frame.Step == step
                ? RealtimeFrameWire.WriteFrame(packet, generation, transportSequence, reliable, step, frame.Commands)
                : 0;
        }

        private const uint CheckpointMagic = 0x50465248; // HRFP
        private const ushort CheckpointVersion = 1;
        private const int DigestBytes = 32;

        // 每个槽保存一个长度前缀，空槽为零，已提交的槽按时间顺序保存帧负载。
        public byte[] ExportCheckpoint()
        {
            using var stream = new MemoryStream();
            using var writer = new BinaryWriter(stream);
            writer.Write(CheckpointMagic);
            writer.Write(CheckpointVersion);
            writer.Write(retained.Length);
            writer.Write(LatestSealed);
            writer.Write(LatestSealTime);
            writer.Write(sequence);
            var packet = new byte[RealtimeFrameWire.PacketLimit];
            for (int age = retained.Length - 1; age >= 0; age--)
            {
                if (age >= LatestSealed)
                {
                    writer.Write((ushort)0);
                    continue;
                }
                int size = WriteRepair(LatestSealed - (uint)age, 0, packet) - PacketHeader.ByteSize;
                writer.Write(checked((ushort)size));
                writer.Write(packet, PacketHeader.ByteSize, size);
            }
            using var hash = SHA256.Create();
            writer.Write(hash.ComputeHash(stream.GetBuffer(), 0, (int)stream.Length));
            return stream.ToArray();
        }

        /// <summary>恢复发布进度与留存帧，接管后仍可为窗口内的缺口生成补包。</summary>
        public static RealtimeFramePublisher RestoreCheckpoint(ReadOnlySpan<byte> data)
        {
            if (data.Length < 24 + DigestBytes || BinaryPrimitives.ReadUInt32LittleEndian(data) != CheckpointMagic ||
                BinaryPrimitives.ReadUInt16LittleEndian(data.Slice(4)) != CheckpointVersion)
                throw new InvalidDataException("Unsupported publisher checkpoint.");

            using var hash = SHA256.Create();
            int length = data.Length - DigestBytes;
            if (!data.Slice(length).SequenceEqual(hash.ComputeHash(data.Slice(0, length).ToArray())))
                throw new InvalidDataException("Corrupt publisher checkpoint.");
            data = data.Slice(0, length);
            int capacity = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(6));
            uint latest = BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(10));
            double time = BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(data.Slice(14)));
            ushort legacySequence = BinaryPrimitives.ReadUInt16LittleEndian(data.Slice(22));
            data = data.Slice(24);
            if (capacity < 1 || capacity > data.Length / sizeof(ushort) ||
                double.IsNaN(time) || double.IsInfinity(time) || time < 0 ||
                (latest == 0 && (time != 0 || legacySequence != 0)))
                throw new InvalidDataException("Invalid publisher checkpoint header.");

            var publisher = new RealtimeFramePublisher(capacity) { sequence = legacySequence };
            publisher.LatestSealed = latest - Math.Min(latest, (uint)capacity);
            Span<OrderedCommand> commands = stackalloc OrderedCommand[RealtimeFrameWire.MaxCommands];
            for (int age = capacity - 1; age >= 0; age--)
            {
                if (data.Length < sizeof(ushort))
                    throw new InvalidDataException("Missing publisher slot.");
                int size = BinaryPrimitives.ReadUInt16LittleEndian(data);
                data = data.Slice(sizeof(ushort));
                if (age >= latest && size == 0)
                    continue;
                if (age >= latest || size > data.Length ||
                    !RealtimeFrameWire.TryReadFrame(data.Slice(0, size), commands, out uint step, out int count) ||
                    step != latest - (uint)age)
                    throw new InvalidDataException("Invalid publisher frame history.");
                publisher.Commit(step, commands.Slice(0, count), time);
                data = data.Slice(size);
            }
            if (!data.IsEmpty)
                throw new InvalidDataException("Trailing publisher checkpoint bytes.");
            return publisher;
        }

        private int Slot(uint step) => (int)(step % (uint)retained.Length);
    }
}
