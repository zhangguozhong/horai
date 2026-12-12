using System;
using System.Buffers.Binary;

namespace Horai
{
    /// <summary>
    /// 可选快照消息体。版本 1 使用小端整数，元信息与数据块共用版本、恢复请求号和传输编号。
    /// 宿主负责外层消息边界与连接归属。解码后仍需核对当前请求号、契约长度并交由会话验证。
    /// </summary>
    public static class SnapshotWire
    {
        public const int HeaderBytes = 37;
        public const int ChunkHeaderBytes = 17;
        private const byte Version = 1;

        private static void Prefix(Span<byte> bytes, long request, uint transferId)
        {
            if (request <= 0 || transferId == 0) throw new ArgumentOutOfRangeException();
            bytes[0] = Version;
            BinaryPrimitives.WriteInt64LittleEndian(bytes.Slice(1), request);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.Slice(9), transferId);
        }

        // 接收端按相同规则均分数据，末块允许更短，禁止产生空块。
        private static bool Valid(int length, int count) =>
            length > 0 && count > 0 && count <= length &&
            1 + (length - 1) / (1 + (length - 1) / count) == count;

        /// <summary>写入正好 HeaderBytes 字节。帧号、传输内容和状态哈希必须来自同一个已提交状态。</summary>
        public static void WriteHeader(Span<byte> bytes, long request, SnapshotTransfer transfer, ulong hash)
        {
            if (bytes.Length != HeaderBytes || !Valid(transfer.Length, transfer.ChunkCount))
                throw new ArgumentException("Invalid snapshot header.");
            Prefix(bytes, request, transfer.Id);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.Slice(13), transfer.Step);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.Slice(17), transfer.Crc);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.Slice(21), hash);
            BinaryPrimitives.WriteInt32LittleEndian(bytes.Slice(29), transfer.Length);
            BinaryPrimitives.WriteInt32LittleEndian(bytes.Slice(33), transfer.ChunkCount);
        }

        /// <summary>按本地长度上限检查头部。解析成功后还要校验请求归属、规则快照大小及授权范围。</summary>
        public static bool TryReadHeader(ReadOnlySpan<byte> bytes, int maxLength, out long request,
            out SnapshotTransfer transfer, out ulong hash)
        {
            request = 0;
            transfer = default;
            hash = 0;
            if (bytes.Length != HeaderBytes || bytes[0] != Version) return false;
            int length = BinaryPrimitives.ReadInt32LittleEndian(bytes.Slice(29));
            int count = BinaryPrimitives.ReadInt32LittleEndian(bytes.Slice(33));
            if (length > maxLength || !Valid(length, count)) return false;
            request = BinaryPrimitives.ReadInt64LittleEndian(bytes.Slice(1));
            transfer = new SnapshotTransfer(BinaryPrimitives.ReadUInt32LittleEndian(bytes.Slice(9)),
                BinaryPrimitives.ReadUInt32LittleEndian(bytes.Slice(13)),
                BinaryPrimitives.ReadUInt32LittleEndian(bytes.Slice(17)), length, count);
            hash = BinaryPrimitives.ReadUInt64LittleEndian(bytes.Slice(21));
            return request > 0 && transfer.Id != 0;
        }

        /// <summary>索引从零开始。返回实际写入长度，发送时只取该长度，不能把缓冲尾部当作快照内容。</summary>
        public static int WriteChunk(Span<byte> bytes, long request, uint transferId, int index, ReadOnlySpan<byte> payload)
        {
            if (index < 0 || payload.IsEmpty || bytes.Length - ChunkHeaderBytes < payload.Length)
                throw new ArgumentException("Invalid snapshot chunk.");
            Prefix(bytes, request, transferId);
            BinaryPrimitives.WriteInt32LittleEndian(bytes.Slice(13), index);
            payload.CopyTo(bytes.Slice(ChunkHeaderBytes));
            return ChunkHeaderBytes + payload.Length;
        }

        /// <summary>返回的 payload 借用原消息缓冲，须在缓冲复用前调用会话的 Chunk 方法。</summary>
        public static bool TryReadChunk(ReadOnlySpan<byte> bytes, out long request, out uint transferId,
            out int index, out ReadOnlySpan<byte> payload)
        {
            request = 0;
            transferId = 0;
            index = -1;
            payload = default;
            if (bytes.Length <= ChunkHeaderBytes || bytes[0] != Version) return false;
            request = BinaryPrimitives.ReadInt64LittleEndian(bytes.Slice(1));
            transferId = BinaryPrimitives.ReadUInt32LittleEndian(bytes.Slice(9));
            index = BinaryPrimitives.ReadInt32LittleEndian(bytes.Slice(13));
            if (request <= 0 || transferId == 0 || index < 0) return false;
            payload = bytes.Slice(ChunkHeaderBytes);
            return true;
        }
    }
}
