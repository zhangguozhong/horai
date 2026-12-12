using System;

namespace Horai
{
    [EnforceDeterminism]
    public sealed class SnapshotRingBuffer
    {
        private readonly byte[] bytes;
        private readonly uint[] ticks;
        private readonly bool[] occupied;
        private readonly int size;

        public SnapshotRingBuffer(int capacity, int snapshotSize)
        {
            if (capacity < 1 || snapshotSize < 1)
                throw new ArgumentOutOfRangeException(capacity < 1 ? nameof(capacity) : nameof(snapshotSize));

            size = snapshotSize;
            bytes = new byte[checked(capacity * size)];
            ticks = new uint[capacity];
            occupied = new bool[capacity];
        }

        // 环形槽位会复用，因此状态字节必须和精确帧号一起保存。取回时校验帧号，防止误读被新帧覆盖的槽。
        public void Capture(uint tick, IFixedStepRule rule)
        {
            int slot = (int)(tick % (uint)ticks.Length);
            rule.Save(bytes.AsSpan(slot * size, size));
            ticks[slot] = tick;
            occupied[slot] = true;
        }

        // 只供同步读取。调用方不能跨 Capture 或恢复持有此视图。
        internal ReadOnlySpan<byte> ReadCaptured(uint tick)
        {
            int slot = (int)(tick % (uint)ticks.Length);
            if (!occupied[slot] || ticks[slot] != tick) throw new InvalidOperationException("Missing checkpoint.");
            return bytes.AsSpan(slot * size, size);
        }

        /// <summary>只接受仍保留的指定帧。返回失败时由调用方选择更早的有效基线或重新请求快照。</summary>
        public bool TryLoad(uint tick, IFixedStepRule rule)
        {
            int slot = (int)(tick % (uint)ticks.Length);
            if (!occupied[slot] || ticks[slot] != tick)
                return false;

            rule.Load(bytes.AsSpan(slot * size, size));
            return true;
        }

        internal void ReplaceAll(uint tick, ReadOnlySpan<byte> state)
        {
            int slot = (int)(tick % (uint)ticks.Length);
            state.CopyTo(bytes.AsSpan(slot * size, size));
            InvalidateAll();
            ticks[slot] = tick;
            occupied[slot] = true;
        }

        public void InvalidateAll() => Array.Clear(occupied, 0, occupied.Length);

        /// <summary>纠正历史后清掉旧时间线上更晚的快照，避免下次回滚又恢复到被推翻的状态。</summary>
        public void InvalidateAfter(uint tick)
        {
            for (int i = 0; i < ticks.Length; i++)
                if (occupied[i] && ticks[i] > tick)
                    occupied[i] = false;
        }
    }
}
