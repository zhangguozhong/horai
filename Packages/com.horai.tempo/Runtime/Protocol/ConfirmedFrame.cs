using System;

namespace Horai
{
    public readonly struct OrderedCommand
    {
        public readonly int Actor;
        public readonly uint Sequence;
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
            this.commands = commands.Length == 0 ? Array.Empty<OrderedCommand>() : commands.ToArray();
        }
    }
}
