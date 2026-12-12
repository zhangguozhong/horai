#nullable enable
using System;

namespace Horai
{
    /// <summary>实时玩法共用的容量和推进预算。双方应使用相同的步长和单帧命令上限。</summary>
    public sealed class HoraiOptions
    {
        public double StepSeconds { get; }
        public int CommandsPerFrame { get; }
        public int ReceiveWindow { get; }
        public int PredictionSteps { get; }
        public int StepsPerUpdate { get; }
        public int RecoveryAttempts { get; }
        public double RecoveryTimeoutSeconds { get; }
        public RecoveryResourceBudget? RecoveryBudget { get; }

        /// <summary>步长以秒为单位。例如每秒 20 步传入 0.05。接收窗口限制缓存，预测步数限制超前量，每次更新步数限制追赶成本。</summary>
        public HoraiOptions(double stepSeconds, int commandsPerFrame = 8, int receiveWindow = 64,
            int predictionSteps = 4, int stepsPerUpdate = 5, int recoveryAttempts = 3, double recoveryTimeoutSeconds = 10,
            RecoveryResourceBudget? recoveryBudget = null)
        {
            if (!(stepSeconds > 0) || double.IsInfinity(stepSeconds))
                throw new ArgumentOutOfRangeException(nameof(stepSeconds));
            if (commandsPerFrame < 1 || commandsPerFrame > RealtimeFrameWire.MaxCommands)
                throw new ArgumentOutOfRangeException(nameof(commandsPerFrame));
            if (receiveWindow < 5 || receiveWindow > int.MaxValue / commandsPerFrame)
                throw new ArgumentOutOfRangeException(nameof(receiveWindow));
            if (predictionSteps < 1 || predictionSteps >= receiveWindow)
                throw new ArgumentOutOfRangeException(nameof(predictionSteps));
            if (stepsPerUpdate < 1) throw new ArgumentOutOfRangeException(nameof(stepsPerUpdate));
            if (recoveryAttempts < 1) throw new ArgumentOutOfRangeException(nameof(recoveryAttempts));
            if (!(recoveryTimeoutSeconds > 0) || double.IsInfinity(recoveryTimeoutSeconds))
                throw new ArgumentOutOfRangeException(nameof(recoveryTimeoutSeconds));

            StepSeconds = stepSeconds;
            CommandsPerFrame = commandsPerFrame;
            ReceiveWindow = receiveWindow;
            PredictionSteps = predictionSteps;
            StepsPerUpdate = stepsPerUpdate;
            RecoveryAttempts = recoveryAttempts;
            RecoveryTimeoutSeconds = recoveryTimeoutSeconds;
            RecoveryBudget = recoveryBudget;
        }

        /// <summary>
        /// 在 Open 之前估算单会话数组载荷，无需创建规则或分配窗口。分块数取服务端实际声明值。
        /// 规则常驻字节由宿主提供，省略时按零计。合计超过 long 时抛出 OverflowException。
        /// </summary>
        public HoraiCapacityEstimate EstimateCapacity(int snapshotBytes, int chunkCount,
            long authorityStateBytes = 0, long predictionStateBytes = 0) =>
            new HoraiCapacityEstimate(this, snapshotBytes, chunkCount, authorityStateBytes, predictionStateBytes);

        // 必须在创建驱动、读取首帧之前核对服务端声明。换代后仍检查同一份契约。
        /// <summary>创建已核对契约的会话。确认规则和预测规则必须是独立实例，避免预测直接修改确认态。</summary>
        public HoraiSession<TRule> OpenChecked<TRule>(SessionContract local, SessionContract remote,
            ushort generation, Func<ArraySegment<byte>, bool, bool> send, TRule authority,
            TRule? prediction = null, bool backgroundVerification = true) where TRule : class, IFixedStepRule
        {
            if (local == null || !local.Matches(remote) || local.Protocol != 1 || authority == null ||
                (local.CommandsPerFrame != 0 && (local.CommandsPerFrame != CommandsPerFrame ||
                    local.SnapshotBytes != authority.SnapshotSize)) ||
                Math.Abs(StepSeconds * local.TickRate - 1) > 1e-6)
                throw new InvalidOperationException("Incompatible rules, tick rate or protocol.");
            var session = Open(generation, send, authority, prediction, backgroundVerification);
            session.RequiredContract = local;
            return session;
        }

        // 鉴权完成后创建。发送函数必须在返回前消费借用的字节，后台线程不参与规则运算。
        public HoraiSession<TRule> Open<TRule>(ushort generation, Func<ArraySegment<byte>, bool, bool> send,
            TRule authority, TRule? prediction = null, bool backgroundVerification = true)
            where TRule : class, IFixedStepRule
        {
            var connection = new RealtimeFrameConnection<TRule>(generation, send, authority, prediction,
                StepSeconds, ReceiveWindow, PredictionSteps, StepsPerUpdate, CommandsPerFrame);
            return new HoraiSession<TRule>(connection, ReceiveWindow, RecoveryAttempts,
                StepsPerUpdate, RecoveryTimeoutSeconds, backgroundVerification, RecoveryBudget);
        }
    }
}
