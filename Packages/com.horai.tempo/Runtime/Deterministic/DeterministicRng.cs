using System;

namespace Horai
{
    // PCG-XSH-RR 64/32. Keep one instance in each simulated world; snapshot State and Stream.
    [EnforceDeterminism]
    public struct DeterministicRng
    {
        public ulong State { get; private set; }
        public ulong Stream { get; private set; }

        /// <summary>从种子和序列编号初始化独立的逻辑随机流。表现层不要消耗这个实例的随机数。</summary>
        public DeterministicRng(ulong seed, ulong sequence)
        {
            State = 0;
            Stream = (sequence << 1) | 1;
            NextUInt();
            State = unchecked(State + seed);
            NextUInt();
        }

        /// <summary>从快照恢复当前状态及流增量。只用开局种子重新初始化会丢失已经消耗的抽样进度。</summary>
        public void Restore(ulong state, ulong stream)
        {
            if ((stream & 1) == 0)
                throw new ArgumentException("A PCG stream increment must be odd.", nameof(stream));
            State = state;
            Stream = stream;
        }

        /// <summary>取一个无符号随机数并推进内部状态。双方调用的次数和顺序都必须一致。</summary>
        public uint NextUInt()
        {
            ulong old = State;
            State = unchecked(old * 6364136223846793005UL + Stream);
            uint mixed = unchecked((uint)(((old >> 18) ^ old) >> 27));
            int rotation = (int)(old >> 59);
            return (mixed >> rotation) | (mixed << ((32 - rotation) & 31));
        }
    }
}
