using System;

namespace Horai
{
    /// <summary>固定步规则的最小契约。确认世界与预测世界各用独立实例，同一初态和有序输入须产生相同结果。</summary>
    public interface IFixedStepRule
    {
        /// <summary>一份完整规则状态占用的固定字节数。通信双方必须约定相同的大小和字段布局。</summary>
        int SnapshotSize { get; }
        /// <summary>从上一帧末推进到 tick 帧末。空命令帧也要更新计时器。预测回滚可能重复执行本步，不能在此扣款或播放音效。</summary>
        void Step(uint tick, ReadOnlySpan<OrderedCommand> commands);
        /// <summary>按固定顺序写满目标区域，包括会影响后续计算的随机流、冷却和实体编号。不要保留调用方的缓冲区。</summary>
        void Save(Span<byte> destination);
        /// <summary>将当前世界替换成快照记录的帧末状态。恢复后应从下一步继续，避免再次执行快照所在帧。</summary>
        void Load(ReadOnlySpan<byte> source);
    }
}
