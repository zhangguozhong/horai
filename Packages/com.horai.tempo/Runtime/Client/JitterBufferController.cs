using System;

namespace Horai
{
    public enum JitterBufferMode
    {
        Underflow,
        Replenish,
        Normal,
        GentleCatchUp,
        FastCatchUp,
        SnapshotJump
    }

    public sealed class JitterBufferController
    {
        private readonly int maxBufferedSteps;
        public int TargetSteps { get; private set; } = 1;

        public JitterBufferController(int maxBufferedSteps)
        {
            if (maxBufferedSteps < 4)
                throw new ArgumentOutOfRangeException(nameof(maxBufferedSteps));

            this.maxBufferedSteps = maxBufferedSteps;
        }

        // 把到包抖动从秒换算成需要预留的逻辑帧数；目标越大，越能容忍迟到，但玩家看到确认结果也越晚。
        public void UpdateTarget(double jitterP95Seconds, double fixedStepSeconds)
        {
            if (!(jitterP95Seconds >= 0) || double.IsInfinity(jitterP95Seconds))
                throw new ArgumentOutOfRangeException(nameof(jitterP95Seconds));
            if (!(fixedStepSeconds > 0) || double.IsInfinity(fixedStepSeconds))
                throw new ArgumentOutOfRangeException(nameof(fixedStepSeconds));

            TargetSteps = (int)Math.Min(4, Math.Max(1, Math.Ceiling(jitterP95Seconds / fixedStepSeconds)));
        }

        // 根据连续可用帧数和计算预算选择播放模式；即使队列里存有更晚的帧，中间的缺口仍会阻塞确认推进。
        /// <summary>只统计从下一步起连续可用的帧。例如缺少第 11 帧时，已收到的第 12 帧不能用于推进第 11 帧。</summary>
        public JitterBufferMode SelectMode(int contiguousSteps, bool computeBudgetExceeded)
        {
            if (contiguousSteps < 0)
                throw new ArgumentOutOfRangeException(nameof(contiguousSteps));
            if (computeBudgetExceeded || contiguousSteps > maxBufferedSteps)
                return JitterBufferMode.SnapshotJump;
            if (contiguousSteps == 0)
                return JitterBufferMode.Underflow;
            if (contiguousSteps < TargetSteps)
                return JitterBufferMode.Replenish;
            if (contiguousSteps == TargetSteps)
                return JitterBufferMode.Normal;
            return contiguousSteps <= TargetSteps + 3 ? JitterBufferMode.GentleCatchUp : JitterBufferMode.FastCatchUp;
        }

        /// <summary>调整播放节奏。每一步模拟对应的游戏时间仍由固定步长决定。</summary>
        public static double PlaybackScale(JitterBufferMode mode) => mode switch
        {
            JitterBufferMode.Underflow => 0,
            JitterBufferMode.Replenish => 0.95,
            JitterBufferMode.Normal => 1,
            JitterBufferMode.GentleCatchUp => 1.10,
            JitterBufferMode.FastCatchUp => 1.25,
            JitterBufferMode.SnapshotJump => 0,
            _ => throw new ArgumentOutOfRangeException(nameof(mode))
        };
    }
}
