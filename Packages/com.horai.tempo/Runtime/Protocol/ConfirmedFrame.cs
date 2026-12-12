using System;

namespace Horai
{
    /// <summary>已经排入某个确认帧的操作。Actor 来自认证绑定，Sequence 用于关联同一玩家的原始请求。</summary>
    public readonly struct OrderedCommand
    {
        public readonly int Actor;
        public readonly uint Sequence;
        /// <summary>玩法定义的操作类型。Argument 的解释由该操作和双方共享的规则版本决定。</summary>
        public readonly int Action;
        public readonly int Argument;

        public OrderedCommand(int actor, uint sequence, int action, int argument)
        {
            Actor = actor;
            Sequence = sequence;
            Action = action;
            Argument = argument;
        }
    }

    /// <summary>一帧封定后的完整命令序列。即使没有命令也占一个逻辑步，接收方不得再按本地到达时间排序。</summary>
    public readonly struct ConfirmedFrame
    {
        private readonly OrderedCommand[] commands;

        public uint Step { get; }
        public ReadOnlySpan<OrderedCommand> Commands => commands;

        public ConfirmedFrame(uint step, ReadOnlySpan<OrderedCommand> commands)
        {
            if (step == 0)
                throw new ArgumentOutOfRangeException(nameof(step));

            Step = step;
            // 保存独立副本，让发送者可以在构造完成后立即复用原缓冲区。
            this.commands = commands.Length == 0 ? Array.Empty<OrderedCommand>() : commands.ToArray();
        }
    }
}
