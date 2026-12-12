using System;
using System.Buffers.Binary;
using Horai;

// 两端编译同一份代码。用“加分”展示顺序、去重和恢复，不依赖 Unity 回调。
public sealed class GameRule : IFixedStepRule
{
    public const int Size = 8;
    public int SnapshotSize => Size;
    public int Count { get; private set; }
    public int Score { get; private set; }

    public void Step(uint step, ReadOnlySpan<OrderedCommand> commands)
    {
        foreach (var input in commands)
        {
            if (Count>=3) break;
            if (input.Action != 1 || input.Argument < 1 || input.Argument > 5) continue;
            Score = checked(Score + input.Argument);
            Count++;
        }
    }

    public void Save(Span<byte> bytes)
    {
        BinaryPrimitives.WriteInt32LittleEndian(bytes, Count);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.Slice(4), Score);
    }

    public void Load(ReadOnlySpan<byte> bytes)
    {
        Count = BinaryPrimitives.ReadInt32LittleEndian(bytes);
        Score = BinaryPrimitives.ReadInt32LittleEndian(bytes.Slice(4));
    }
}

public static class Game
{
    public static readonly HoraiOptions Options = new HoraiOptions(.05);
    public static readonly SessionContract Contract = new SessionContract(
        "1","score","score-v1","local-v1",1,20,
        SessionContract.VerifiedQueries | SessionContract.RecoveryEvidence |
        SessionContract.CapacityReasons | SessionContract.SequenceConflicts)
        .Bind(Options,GameRule.Size,verificationInterval:5);
}
