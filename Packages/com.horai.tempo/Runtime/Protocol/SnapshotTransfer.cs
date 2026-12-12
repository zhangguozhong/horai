using System;

namespace Horai
{
    public readonly struct SnapshotTransfer
    {
        public readonly uint Id, Step, Crc;
        public readonly int Length, ChunkCount;

        /// <summary>描述一次快照传输。总长度按字节计算，块数用于推导每块边界，重试时更换传输编号。</summary>
        public SnapshotTransfer(uint id, uint step, uint crc, int length, int chunkCount)
        {
            Id = id;
            Step = step;
            Crc = crc;
            Length = length;
            ChunkCount = chunkCount;
        }

#if UNITY_5_3_OR_NEWER
        private static readonly Unity.Profiling.ProfilerMarker CrcMarker = new Unity.Profiling.ProfilerMarker("Horai.Snapshot.CRC");
#endif
        private static readonly uint[] CrcTable = BuildCrcTable();

        // Reflected IEEE CRC-32. Each successive table advances the byte by another eight bits.
        // 一次准备好连续四个字节位置的查表结果，校验时直接复用，避免为每个分块重新生成表。
        private static uint[] BuildCrcTable()
        {
            var table = new uint[4 * 256];
            for (int i = 0; i < 256; i++)
            {
                uint value = (uint)i;
                for (int bit = 0; bit < 8; bit++)
                    value = (value >> 1) ^ ((value & 1) == 0 ? 0u : 0xedb88320u);
                table[i] = value;
            }
            for (int i = 256; i < table.Length; i++)
            {
                uint prior = table[i - 256];
                table[i] = (prior >> 8) ^ table[prior & 255];
            }
            return table;
        }

        // 在连续快照字节上计算 CRC-32；不同分块方式应得到相同结果。这里校验传输内容，规则一致性由状态或回放校验另行判断。
        public static uint Checksum(ReadOnlySpan<byte> bytes)
        {
#if UNITY_5_3_OR_NEWER
            using var scope = CrcMarker.Auto();
#endif
            uint value = uint.MaxValue;
            int offset = 0;
            for (; offset <= bytes.Length - 4; offset += 4)
            {
                // Fold four wire-order bytes. Explicit byte reads also handle unaligned spans.
                value = CrcTable[768 + ((value ^ bytes[offset]) & 255)]
                    ^ CrcTable[512 + (((value >> 8) ^ bytes[offset + 1]) & 255)]
                    ^ CrcTable[256 + (((value >> 16) ^ bytes[offset + 2]) & 255)]
                    ^ CrcTable[(value >> 24) ^ bytes[offset + 3]];
            }
            for (; offset < bytes.Length; offset++)
                value = (value >> 8) ^ CrcTable[(value ^ bytes[offset]) & 255];
            return ~value;
        }
    }
}
