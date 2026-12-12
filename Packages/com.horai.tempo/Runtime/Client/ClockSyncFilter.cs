using System;

namespace Horai
{
    public sealed class ClockSyncFilter
    {
        private readonly Sample[] samples = new Sample[16];
        private readonly Sample[] ranked = new Sample[16];
        private int count, cursor;
        public double OffsetSeconds { get; private set; }
        public double TargetOffsetSeconds { get; private set; }
        public double RoundTripSeconds { get; private set; }

        // t0/t3 are client monotonic seconds; t1/t2 are server monotonic seconds.
        // t0、t3 是客户端发出和收到回复的时刻，t1、t2 是服务端收到和发出的时刻。往返时间扣除服务端处理时间，再从低延迟样本估算时差。
        // 换代后各节点的单调时钟原点可能完全不同，首个新样本应直接建立基准。
        internal void Reset()
        {
            count = cursor = 0;
            OffsetSeconds = TargetOffsetSeconds = RoundTripSeconds = 0;
        }

        public bool Add(double t0, double t1, double t2, double t3)
        {
            if (!Finite(t0) || !Finite(t1) || !Finite(t2) || !Finite(t3) || t3 < t0 || t2 < t1)
                return false;
            double rtt = (t3 - t0) - (t2 - t1);
            double offset = ((t1 - t0) + (t2 - t3)) / 2;
            if (!Finite(offset) || rtt < 0 || rtt > 5)
                return false;

            samples[cursor] = new Sample(rtt, offset);
            cursor = (cursor + 1) % samples.Length;
            if (count < samples.Length) count++;
            for (int i = 0; i < count; i++)
            {
                int j = i;
                while (j > 0 && ranked[j - 1].Rtt > samples[i].Rtt)
                {
                    ranked[j] = ranked[j - 1];
                    j--;
                }
                ranked[j] = samples[i];
            }
            // 取往返时间最短的四分之一样本并向上取整，减少排队延迟对时钟偏移估算的影响。
            int take = (count + 3) / 4;
            double sumOffset = 0, sumRtt = 0;
            for (int i = 0; i < take; i++)
            {
                sumOffset += ranked[i].Offset;
                sumRtt += ranked[i].Rtt;
            }
            TargetOffsetSeconds = sumOffset / take;
            RoundTripSeconds = sumRtt / take;
            if (count == 1) OffsetSeconds = TargetOffsetSeconds;
            return true;
        }

        // 平滑调整对时偏移，避免一次迟到的对时回包让封帧时间估计突然跳变。
        public void Advance(double elapsedSeconds)
        {
            if (!Finite(elapsedSeconds) || elapsedSeconds <= 0)
                return;
            double difference = TargetOffsetSeconds - OffsetSeconds;
            double maximum = elapsedSeconds * 0.05;
            OffsetSeconds += Math.Max(-maximum, Math.Min(maximum, difference));
        }

        private static bool Finite(double number) => !double.IsNaN(number) && !double.IsInfinity(number);

        private readonly struct Sample
        {
            public readonly double Rtt, Offset;
            public Sample(double rtt, double offset) { Rtt = rtt; Offset = offset; }
        }
    }
}
