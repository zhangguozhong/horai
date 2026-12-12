using System;

namespace Horai
{
    // PCG-XSH-RR 64/32. Keep one instance in each simulated world; snapshot State and Stream.
    [EnforceDeterminism]
    public struct DeterministicRng
    {
        public ulong State { get; private set; }
        public ulong Stream { get; private set; }

        public DeterministicRng(ulong seed, ulong sequence)
        {
            State = 0;
            Stream = (sequence << 1) | 1;
            NextUInt();
            State = unchecked(State + seed);
            NextUInt();
        }

        public void Restore(ulong state, ulong stream)
        {
            if ((stream & 1) == 0)
                throw new ArgumentException("A PCG stream increment must be odd.", nameof(stream));
            State = state;
            Stream = stream;
        }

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
