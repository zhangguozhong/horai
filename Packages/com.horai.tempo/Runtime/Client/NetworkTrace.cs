using System;

namespace Horai
{
    public enum NetworkStage : byte { Input, Sent, Received, Ack, Applied, Presented, Wait }

    // 时间戳取本机单调时钟。跨机只能按会话及事件标识关联，不能直接相减。
    public readonly struct NetworkSample
    {
        public readonly long TimeUs;
        public readonly uint Sequence;
        public readonly NetworkStage Stage;
        public readonly int Path, Value;
        public NetworkSample(long timeUs, uint sequence, NetworkStage stage, int path, int value)
        {
            TimeUs = timeUs;
            Sequence = sequence;
            Stage = stage;
            Path = path;
            Value = value;
        }
    }

    // 单写线程，每条消息流每局一份。离线导出前先停止写入，或在同一线程分段复制。
    public sealed class NetworkTrace
    {
        private readonly NetworkSample[] ring;
        private int head;
        public ulong Match { get; }
        public int Count { get; private set; }
        public long Overwritten { get; private set; }
        public NetworkTrace(ulong match, int capacity)
        {
            if (capacity <= 0) throw new ArgumentOutOfRangeException(nameof(capacity));
            Match = match;
            ring = new NetworkSample[capacity];
        }
        public NetworkSample this[int offset]
        {
            get
            {
                if ((uint)offset >= (uint)Count) throw new ArgumentOutOfRangeException(nameof(offset));
                return ring[(int)(((long)head + offset) % ring.Length)];
            }
        }

        public void Record(long timeUs, uint sequence, NetworkStage stage, int path = 0, int value = 0)
        {
            if (timeUs < 0 || (Count > 0 && timeUs < this[Count - 1].TimeUs))
                throw new ArgumentOutOfRangeException(nameof(timeUs));
            if (Count == ring.Length)
            {
                Overwritten++;
                ring[head] = new NetworkSample(timeUs, sequence, stage, path, value);
                head = (head + 1) % ring.Length;
                return;
            }
            ring[(int)(((long)head + Count) % ring.Length)] = new NetworkSample(timeUs, sequence, stage, path, value);
            Count++;
        }

        // 只取首次发出至首次完成，重发不可人为缩短延迟。缺任一端点时不输出样本。
        public bool TryElapsed(uint sequence, NetworkStage start, NetworkStage end, out long microseconds)
        {
            microseconds = 0;
            long first = -1;
            if (start == end) return false;
            for (int i = 0; i < Count; i++)
            {
                var s = this[i];
                if (s.Sequence != sequence) continue;
                if (s.Stage == start && first < 0) first = s.TimeUs;
                if (s.Stage != end) continue;
                if (first < 0) return false;
                microseconds = s.TimeUs - first;
                return true;
            }
            return false;
        }

        // 导出阶段使用调用方提供的空间，按最近秩取分位数，保留零值。
        public int Percentile(NetworkStage stage, int percent, Span<int> scratch, out int samples)
        {
            if (percent < 1 || percent > 100) throw new ArgumentOutOfRangeException(nameof(percent));
            samples = 0;
            for (int i = 0; i < Count; i++)
            {
                var s = this[i];
                if (s.Stage != stage) continue;
                if (samples == scratch.Length) throw new ArgumentException("Insufficient scratch capacity");
                int j = samples++;
                while (j > 0 && scratch[j - 1] > s.Value) { scratch[j] = scratch[j - 1]; j--; }
                scratch[j] = s.Value;
            }
            return samples == 0 ? 0 : scratch[(int)(((long)samples * percent - 1) / 100)];
        }
    }
}
