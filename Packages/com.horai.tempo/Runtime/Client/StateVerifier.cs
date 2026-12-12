#nullable enable
using System;

namespace Horai
{
    public enum VerificationResult { Pending, Match, Mismatch, Duplicate, HistoryUnavailable, Conflict }

    // The session thread supplies confirmed states and server expectations in either order.
    public sealed class StateVerifier
    {
        private struct Sample
        {
            public uint Step;
            public ulong? Actual, Expected;
        }

        private readonly uint interval;
        private readonly Sample[] samples;
        private int head, count;

        public StateVerifier(int interval, int capacity = 64)
        {
            if (interval <= 0) throw new ArgumentOutOfRangeException(nameof(interval));
            if (capacity <= 0) throw new ArgumentOutOfRangeException(nameof(capacity));
            this.interval = (uint)interval;
            samples = new Sample[capacity];
        }

        // Snapshot checks may still explicitly supply any step, including the initial state.
        /// <summary>只在约定的非零步号采样。比较对象是同一局、同一可见范围下的帧末状态。</summary>
        public bool ShouldSample(uint step) => step != 0 && step % interval == 0;

        public VerificationResult Local(uint step, ulong hash) => Record(step, hash, remote: false);
        public VerificationResult Remote(uint step, ulong hash) => Record(step, hash, remote: true);

        // 恢复期间候选帧可大幅前跳再回退。满窗时拒绝新记录，不能挤掉重试仍可能用到的权威值。
        internal VerificationResult RemoteDuringRecovery(uint step, ulong hash) =>
            Record(step, hash, remote: true, allowEviction: false);

        // 重建后可以继续使用范围内的权威期望值，但本地实际值必须由新的时间线重新计算。
        internal void RetainExpected(uint first, ulong last)
        {
            int kept = 0;
            for (int i = 0; i < count; i++)
            {
                Sample sample = At(i);
                if (!sample.Expected.HasValue || sample.Step < first || sample.Step > last) continue;
                sample.Actual = null;
                At(kept++) = sample;
            }
            count = kept;
        }

        public bool TryExpected(uint step, out ulong hash)
        {
            int index = Find(step);
            ulong? expected = index < 0 ? null : At(index).Expected;
            hash = expected.GetValueOrDefault();
            return expected.HasValue;
        }

        public void Reset() => head = count = 0;

        private ref Sample At(int index) => ref samples[(head + index) % samples.Length];

        // Search newest first. As in Array.BinarySearch, a miss gives the complemented insertion index.
        private int Find(uint step)
        {
            int i = count - 1;
            while (i >= 0 && At(i).Step > step) i--;
            return i >= 0 && At(i).Step == step ? i : ~(i + 1);
        }

        // 任意一方都可以先到。历史不足、同侧证据冲突和双方计算不一致需要分别处理。
        private VerificationResult Record(uint step, ulong hash, bool remote, bool allowEviction = true)
        {
            int index = Find(step);
            if (index < 0)
            {
                index = ~index;
                if (count == samples.Length)
                {
                    if (!allowEviction || index == 0) return VerificationResult.HistoryUnavailable;
                    head = (head + 1) % samples.Length;
                    count--;
                    index--;
                }

                // In-order steps append without moving entries. Keep late arrivals in step order.
                for (int i = count; i > index; i--) At(i) = At(i - 1);
                At(index) = new Sample { Step = step };
                count++;
            }

            ref Sample sample = ref At(index);
            ref ulong? side = ref (remote ? ref sample.Expected : ref sample.Actual);
            if (side.HasValue)
                return side == hash ? VerificationResult.Duplicate : VerificationResult.Conflict;
            side = hash;
            if (!sample.Actual.HasValue || !sample.Expected.HasValue)
                return VerificationResult.Pending;
            return sample.Actual == sample.Expected ? VerificationResult.Match : VerificationResult.Mismatch;
        }
    }
}
