using System;

namespace Horai
{
    // 仅管理表现时间，业务方按返回步数顺序消费连续帧。快照或换代后 Reset。
    public sealed class PlaybackClock
    {
        private readonly double stepMs;
        private readonly int target;
        private double credit, silence, hold, longGap;
        private long lastTail;
        private bool starved;
        public int Reserve { get; private set; }
        public float Fraction => starved ? 1f : (float)Math.Clamp(credit, 0, 1);

        public PlaybackClock(double stepMilliseconds, int targetSteps = 4)
        {
            if (!(stepMilliseconds >= 1 && stepMilliseconds <= 1000))
                throw new ArgumentOutOfRangeException(nameof(stepMilliseconds));
            if (targetSteps < 1 || targetSteps > 32) throw new ArgumentOutOfRangeException(nameof(targetSteps));
            stepMs = stepMilliseconds;
            target = targetSteps;
            Reset(target - 1);
        }

        public void Reset(int startupSteps)
        {
            if (startupSteps < 0) throw new ArgumentOutOfRangeException(nameof(startupSteps));
            credit = -startupSteps;
            starved = false;
            silence = hold = longGap = 0;
            Reserve = 0;
            lastTail = 0;
        }

        public static double GapRate(double rate, int reserve, double silenceSeconds, int available, bool stalled)
        {
            if (reserve <= 0 || stalled || silenceSeconds <= .032 || silenceSeconds >= .2 ||
                available < 1 || available > 4) return rate;
            return Math.Min(rate, Math.Max(.70, 1 - (silenceSeconds - .02) * 6));
        }

        // tail 是连续确认的队尾，不能用队列长度代替。只学习短暂到包抖动，不学习主线程长暂停。
        public int Advance(double seconds, long tail, int available, bool brake, out int due)
        {
            if (!(seconds >= 0) || double.IsInfinity(seconds) || tail < lastTail || available < 0)
                throw new ArgumentException("Invalid sample or timeline. Reset after snapshot.");
            double dt = Math.Min(.10, seconds);
            silence += dt;
            hold -= dt;
            longGap -= dt;
            if (tail != lastTail)
            {
                if (lastTail != 0 && dt < .05 && silence >= .049 && silence < .25)
                {
                    Reserve = Math.Max(Reserve, Math.Clamp((int)Math.Round(silence * (1000 / stepMs)) - target, 1, 5));
                    hold = .85;
                    if (silence >= .099) longGap = .85;
                }
                lastTail = tail;
                silence = 0;
            }
            if (Reserve > 0 && hold <= 0) { Reserve--; hold = .6; }
            double elapsed = dt * 1000 / stepMs;
            double excess = available - credit - elapsed - (target + Reserve);
            double rate = excess > 0 ? 1 + Math.Min(.10, excess * .025) : 1;
            if (credit < 0 || starved) rate = 1;
            if (Reserve >= 3 && longGap > 0 && silence > .032 && silence < .2 &&
                available > 0 && available < 8 && !starved) rate = Math.Max(.70, 1 - silence * 3);
            if (brake) rate = GapRate(rate, Reserve, silence, available, starved);
            credit += elapsed * rate;
            due = Math.Max(0, (int)credit);
            credit -= due;
            int ceiling = Math.Max(target, 10) + Math.Max(0, Reserve - 3);
            if (available > due + ceiling) due += Math.Min(4, 1 + (available - due - ceiling - 1) / 5);
            if (available > 32) due = Math.Max(due, Math.Min(32, available - ceiling));
            // 限制每次调用的消费预算，其余帧仍保留在调用方队列。
            due = Math.Min(32, due);
            int shown = Math.Min(available, due);
            if (due > 0) starved = shown < due;
            return shown;
        }
    }
}
