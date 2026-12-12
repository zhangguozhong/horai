using System;
using System.Buffers.Binary;

namespace Horai
{
    [Flags]
    public enum PacketFlags : byte
    {
        ReliableOrdered = 0,
        UnreliableSequenced = 1,
        Fragmented = 2,
        Compressed = 4
    }

    // Encodes the logical header. Authentication and the full transport MTU are handled by the adapter.
    public readonly struct PacketHeader
    {
        public const int ByteSize = 9;
        public const int MaxPayloadBytes = 1200;
        private const PacketFlags Allowed = PacketFlags.UnreliableSequenced | PacketFlags.Fragmented | PacketFlags.Compressed;

        public readonly byte Version;
        public readonly PacketFlags Flags;
        public readonly byte MessageType;
        public readonly ushort ConnectionGeneration;
        public readonly ushort TransportSequence;
        public readonly ushort PayloadLength;

        public PacketHeader(byte version, PacketFlags flags, byte messageType, ushort connectionGeneration,
            ushort transportSequence, ushort payloadLength)
        {
            if (!IsValid(version, flags, messageType, transportSequence, payloadLength))
                throw new ArgumentException("Invalid protocol header fields.");
            Version = version;
            Flags = flags;
            MessageType = messageType;
            ConnectionGeneration = connectionGeneration;
            TransportSequence = transportSequence;
            PayloadLength = payloadLength;
        }

        public void Write(Span<byte> destination)
        {
            if (destination.Length < ByteSize || !IsValid(Version, Flags, MessageType, TransportSequence, PayloadLength))
                throw new ArgumentException("A valid header and a nine-byte destination are required.");

            destination[0] = (byte)(0xb0 | Version);
            destination[1] = (byte)Flags;
            destination[2] = MessageType;
            BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(3), ConnectionGeneration);
            BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(5), TransportSequence);
            BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(7), PayloadLength);
        }

        // Expects one authenticated packet with any external authentication tag already removed.
        // 适配器先验证外层报文，再交给这里检查逻辑头和长度；连接代次用于区分重连前后的包。
        public static bool TryRead(ReadOnlySpan<byte> packet, byte expectedVersion, out PacketHeader header)
        {
            header = default;
            if (packet.Length < ByteSize || (packet[0] & 0xf0) != 0xb0 || (packet[0] & 0x0f) != expectedVersion)
                return false;

            var flags = (PacketFlags)packet[1];
            ushort sequence = BinaryPrimitives.ReadUInt16LittleEndian(packet.Slice(5));
            ushort size = BinaryPrimitives.ReadUInt16LittleEndian(packet.Slice(7));
            if (packet.Length != ByteSize + size || !IsValid(expectedVersion, flags, packet[2], sequence, size))
                return false;

            ushort generation = BinaryPrimitives.ReadUInt16LittleEndian(packet.Slice(3));
            header = new PacketHeader(expectedVersion, flags, packet[2], generation, sequence, size);
            return true;
        }

        private static bool IsValid(byte version, PacketFlags flags, byte messageType, ushort sequence, ushort size) =>
            version is > 0 and <= 15 && (flags & ~Allowed) == 0 && messageType != 0 &&
            size <= MaxPayloadBytes && ((flags & PacketFlags.UnreliableSequenced) != 0 || sequence == 0);
    }
}
