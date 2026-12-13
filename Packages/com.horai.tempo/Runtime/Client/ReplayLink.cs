using System;

namespace Horai
{
    // 使用虚拟微秒时钟。在回放端重放同一组输入、故障和发送时刻，无线程和实时时钟依赖。
    public readonly struct LinkFault
    {
        public readonly long DelayUs, DuplicateAfterUs;
        public readonly bool Drop;
        public LinkFault(long delayUs, bool drop = false, long duplicateAfterUs = 0)
        {
            if (delayUs < 0 || duplicateAfterUs < 0) throw new ArgumentOutOfRangeException(nameof(delayUs));
            DelayUs = delayUs;
            Drop = drop;
            DuplicateAfterUs = duplicateAfterUs;
        }
    }

    // 每条路径一份。到达时刻相同时保留提交顺序。T 应为值快照，避免引用可变的外部缓冲。
    public sealed class ReplayLink<T> where T : struct
    {
        private struct Entry { public long At; public T Value; }
        private readonly Entry[] entries;
        public int Count { get; private set; }
        public long NowUs { get; private set; }
        public ReplayLink(int capacity)
        {
            if (capacity <= 0) throw new ArgumentOutOfRangeException(nameof(capacity));
            entries = new Entry[capacity];
        }

        public void AdvanceTo(long timeUs)
        {
            if (timeUs < NowUs) throw new ArgumentOutOfRangeException(nameof(timeUs));
            NowUs = timeUs;
        }

        // 返回 false 只表示模拟器容量不足，不能将测试工具溢出计为网络丢包。
        public bool Schedule(in T value, LinkFault fault)
        {
            if (fault.Drop) return true;
            bool copy = fault.DuplicateAfterUs > 0;
            if (entries.Length - Count < (copy ? 2 : 1)) return false;
            long arrival = checked(NowUs + fault.DelayUs);
            long duplicate = checked(arrival + fault.DuplicateAfterUs);
            Insert(value, arrival);
            if (copy) Insert(value, duplicate);
            return true;
        }

        private void Insert(in T value, long at)
        {
            int i = Count++;
            while (i > 0 && entries[i - 1].At <= at)
            {
                entries[i] = entries[i - 1];
                i--;
            }
            entries[i] = new Entry { At = at, Value = value };
        }

        public bool TryReceive(out T value, out long arrivalUs)
        {
            value = default;
            arrivalUs = 0;
            if (Count == 0 || entries[Count - 1].At > NowUs) return false;
            var entry = entries[--Count];
            entries[Count] = default;
            value = entry.Value;
            arrivalUs = entry.At;
            return true;
        }
    }
}
