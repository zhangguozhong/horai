#nullable enable
using System;
using System.Buffers.Binary;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace Horai
{
    // An ordered stream adapter. At most one writer and one reader operate on a connection.
    public static class ReliablePacketStream
    {
        public static async Task WriteAsync(Stream stream, byte messageType, ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken = default)
        {
            if (payload.Length > PacketHeader.MaxPayloadBytes)
                throw new ArgumentOutOfRangeException(nameof(payload));
            var packet = new byte[PacketHeader.ByteSize + payload.Length];
            new PacketHeader(1, PacketFlags.ReliableOrdered, messageType, 1, 0, (ushort)payload.Length).Write(packet);
            payload.CopyTo(packet.AsMemory(PacketHeader.ByteSize));
            await stream.WriteAsync(packet.AsMemory(), cancellationToken).ConfigureAwait(false);
        }

        public static async Task<byte[]?> ReadAsync(Stream stream, byte expectedMessageType,
            CancellationToken cancellationToken = default)
        {
            var headerBytes = new byte[PacketHeader.ByteSize];
            if (!await Fill(stream, headerBytes.AsMemory(), true, cancellationToken).ConfigureAwait(false))
                return null;
            ushort size = BinaryPrimitives.ReadUInt16LittleEndian(headerBytes.AsSpan(7));
            if (size > PacketHeader.MaxPayloadBytes)
                throw new InvalidDataException("Reliable payload exceeds the protocol limit.");

            var packet = new byte[PacketHeader.ByteSize + size];
            headerBytes.CopyTo(packet, 0);
            if (!PacketHeader.TryRead(packet, 1, out var header) || header.ConnectionGeneration != 1 ||
                header.Flags != PacketFlags.ReliableOrdered || header.MessageType != expectedMessageType)
                throw new InvalidDataException("Invalid reliable frame header.");
            var payload = new byte[size];
            await Fill(stream, payload.AsMemory(), false, cancellationToken).ConfigureAwait(false);
            return payload;
        }

        // 流的一次读取可能只有半条消息。循环读满目标区域，只有允许结束的位置才接受无数据的 EOF。
        // 循环读满当前段，避免把一次短读取误当作消息边界。完整消息之间的断开与读到半包时断开分别处理。
        private static async Task<bool> Fill(Stream stream, Memory<byte> buffer, bool allowEof,
            CancellationToken cancellationToken)
        {
            for (int offset = 0; offset < buffer.Length;)
            {
                int count = await stream.ReadAsync(buffer.Slice(offset), cancellationToken).ConfigureAwait(false);
                if (count == 0)
                {
                    if (offset == 0 && allowEof)
                        return false;
                    throw new EndOfStreamException("Reliable frame ended early.");
                }
                offset += count;
            }
            return true;
        }
    }
}
