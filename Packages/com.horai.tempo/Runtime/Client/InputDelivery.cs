using System;

namespace Horai
{
    public static class InputDelivery
    {
        // 边沿立即发送；周期发送保留原相位，长暂停后不突发补发过期的方向。
        public static bool TrySchedule(double now, double period, bool edge, ref double next)
        {
            if (!(period > 0) || double.IsInfinity(period) || !(now >= 0) || double.IsInfinity(now)
                || !(next >= 0) || double.IsInfinity(next)) return false;
            if (!edge && now < next) return false;
            next = edge || now - next > period ? now + period : next + period;
            return true;
        }
    }

    // 有界未确认队列。只接受已鉴权的连续前缀 ACK，队列满时拒绝覆盖独立动作。
    public sealed class InputOutbox<T> where T : struct
    {
        private readonly T[] values;
        private int head;
        public uint LastSent { get; private set; }
        public uint Confirmed { get; private set; }
        public int Count => (int)(LastSent - Confirmed);

        public InputOutbox(int capacity)
        {
            if (capacity < 1) throw new ArgumentOutOfRangeException(nameof(capacity));
            values = new T[capacity];
        }

        private int Index(int offset) => (int)(((long)head + offset) % values.Length);

        public bool TryAdd(in T input, out uint sequence)
        {
            sequence = 0;
            if (Count == values.Length || LastSent == uint.MaxValue) return false;
            values[Index(Count)] = input;
            sequence = ++LastSent;
            return true;
        }

        // 可把最老的未确认操作与本次新输入一并发送，丢尾包时由调用方按时钟单独重试。
        public bool TryRead(int offset, out uint sequence, out T input)
        {
            sequence = 0;
            input = default;
            if ((uint)offset >= (uint)Count) return false;
            sequence = Confirmed + (uint)offset + 1;
            input = values[Index(offset)];
            return true;
        }

        public bool Acknowledge(uint through)
        {
            if (through <= Confirmed || through > LastSent) return false;
            while (Confirmed < through)
            {
                values[head] = default;
                head = Index(1);
                Confirmed++;
            }
            return true;
        }
    }

    // 收件方只在输入已可靠入队后调用，窗口以外需重发或恢复，不能跳过缺口。
    public struct AckPrefix
    {
        public uint Through { get; private set; }
        private ulong pending;
        public bool Mark(uint sequence)
        {
            if (sequence <= Through || sequence - Through > 64) return false;
            ulong bit = 1UL << (int)(sequence - Through - 1);
            if ((pending & bit) != 0) return false;
            pending |= bit;
            while ((pending & 1) != 0) { pending >>= 1; Through++; }
            return true;
        }
    }
}
