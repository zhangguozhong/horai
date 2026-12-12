using System;
using System.Buffers.Binary;
using Horai;

// 两端编译同一份代码。用“加分”展示顺序、去重和恢复，不依赖 Unity 回调。
public sealed class GameRule : IFixedStepRule, ITerminalRule
{
    public bool IsTerminal => Count >= 3;
    public const int Size = 8;
    public int SnapshotSize => Size;
    public int Count { get; private set; }
    public int Score { get; private set; }

    // 双方按同一顺序消费命令。最多接受三次有效加分，同一帧也可能收到多条命令。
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

    // 快照前四字节记录有效次数，后四字节记录总分。次数会影响后续判定，不能只保存分数。
    public void Save(Span<byte> bytes)
    {
        BinaryPrimitives.WriteInt32LittleEndian(bytes, Count);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.Slice(4), Score);
    }

    // 直接覆盖为指定帧末的值。恢复时不要重新触发加分事件。
    public void Load(ReadOnlySpan<byte> bytes)
    {
        Count = BinaryPrimitives.ReadInt32LittleEndian(bytes);
        Score = BinaryPrimitives.ReadInt32LittleEndian(bytes.Slice(4));
    }
}

// 客户端和服务端共用这份契约。更改计分规则或快照布局时同步更新版本，避免不同算法进入同一局。
public static class Game
{
    public static readonly HoraiOptions Options = new HoraiOptions(.05);
    public static readonly SessionContract Contract = new SessionContract(
        "1","score","score-v1","local-v1",1,20,
        SessionContract.VerifiedQueries | SessionContract.RecoveryEvidence |
        SessionContract.CapacityReasons | SessionContract.SequenceConflicts)
        .Bind(Options,GameRule.Size,verificationInterval:5);
}
