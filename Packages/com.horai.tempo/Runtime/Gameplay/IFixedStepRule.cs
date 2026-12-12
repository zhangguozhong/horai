using System;

namespace Horai
{
    public interface IFixedStepRule
    {
        int SnapshotSize { get; }
        void Step(uint tick, ReadOnlySpan<OrderedCommand> commands);
        void Save(Span<byte> destination);
        void Load(ReadOnlySpan<byte> source);
    }
}
