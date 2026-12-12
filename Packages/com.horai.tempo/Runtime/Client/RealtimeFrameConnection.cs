#nullable enable
using System;

namespace Horai
{
    // One match session, rebound only after the next generation authenticates. The send delegate must consume the borrowed bytes synchronously.
    public sealed class RealtimeFrameConnection<TRule> where TRule : class, IFixedStepRule
    {
        private ushort generation;
        public ushort Generation => generation;
        private Func<ArraySegment<byte>, bool, bool> send;
        private readonly OrderedCommand[] decode;
        internal int CommandCapacity => decode.Length;
        private readonly double fixedStep;
        private readonly double[] arrivalJitter = new double[32];
        private readonly double[] rankedJitter = new double[32];
        private uint lastRealtimeStep;
        private double lastRealtimeArrival = double.NegativeInfinity;
        private int jitterCount, jitterCursor;
        private readonly byte[] inputPacket = new byte[RealtimeInputWire.MaxPacketBytes];
        private readonly byte[] repairPacket = new byte[PacketHeader.ByteSize + 8];
        private TransportSeqFilter sequence;
        private SnapshotRecoveryCoordinator? recovery;

        public LockstepClientDriver<TRule> Driver { get; }
        public double JitterP95Seconds { get; private set; }
        internal readonly SafeSignal<InputRuling> inputHistoryUnavailable = new SafeSignal<InputRuling>();
        public event Action<InputRuling>? InputHistoryUnavailable
        {
            add => inputHistoryUnavailable.Add(value);
            remove => inputHistoryUnavailable.Remove(value);
        }
        internal event Action<uint>? MissingHistory;
        internal event Action<uint>? RecoveryProgress;

        public RealtimeFrameConnection(ushort generation, Func<ArraySegment<byte>, bool, bool> send,
            TRule authority, TRule? prediction, double fixedStep, int receiveWindow = 64,
            int maxPredictSteps = 4, int maxStepsPerUpdate = 5, int commandsPerFrame = 8)
        {
            if (generation == 0 || commandsPerFrame < 1 || commandsPerFrame > RealtimeFrameWire.MaxCommands)
                throw new ArgumentOutOfRangeException(nameof(generation));
            this.generation = generation;
            this.fixedStep = fixedStep;
            this.send = send ?? throw new ArgumentNullException(nameof(send));
            decode = new OrderedCommand[commandsPerFrame];
            Driver = new LockstepClientDriver<TRule>(authority, prediction, fixedStep, receiveWindow,
                maxPredictSteps, maxStepsPerUpdate, SendRepairRange, commandsPerFrame);
            Driver.SnapshotInstalled += ResetTransportSequence;
        }

        // 重连鉴权成功后再更换连接代次与发送函数。旧包即使晚到，也不能推进新连接的确认帧。
        /// <summary>切换到更高的已认证代次，同时替换发送回调。旧连接上的传输序号不能延续为新通道的基线。</summary>
        public bool RebindGeneration(ushort nextGeneration, Func<ArraySegment<byte>, bool, bool> nextSend)
        {
            if (nextGeneration <= generation || nextSend == null)
                return false;
            generation = nextGeneration;
            send = nextSend;
            recovery?.Retire();
            recovery = null;
            ResetTransportSequence();
            Driver.ResetRemoteClock();
            Driver.RestartRecovery();
            return true;
        }

        public bool TrySendInput(RealtimeInputRequest request)
        {
            if (request.Sequence == 0 || request.SubmitStep == 0 || request.ExpireStep < request.SubmitStep)
                return false;
            int size = RealtimeInputWire.WriteSubmit(inputPacket, generation, request);
            return send(new ArraySegment<byte>(inputPacket, 0, size), true);
        }

        // 仅在协商 VerifiedQueries 后使用。查询携带原请求，不能将未收录的输入重新入队。
        public bool TryQueryInput(RealtimeInputRequest input)
        {
            if (input.Sequence == 0)
                return false;
            int size = Driver.PendingInputs?.RequiresEvidence(input.Sequence) == true
                ? RealtimeInputWire.WriteRecoveryQuery(inputPacket, generation, input)
                : RealtimeInputWire.WriteVerifiedQuery(inputPacket, generation, input);
            return send(new ArraySegment<byte>(inputPacket, 0, size), true);
        }

        public bool TryQueryInput(uint sequence)
        {
            if (sequence == 0)
                return false;
            int size = RealtimeInputWire.WriteQuery(inputPacket, generation, sequence);
            return send(new ArraySegment<byte>(inputPacket, 0, size), true);
        }

        // The snapshot adapter attaches after accepting the transfer metadata. Its owner drives chunk/gap recovery.
        public void AttachRecovery(SnapshotRecoveryCoordinator? active) => recovery = active;

        public int Update(double now, double elapsed, bool computeBudgetExceeded = false) =>
            Driver.Update(now, elapsed, JitterP95Seconds, computeBudgetExceeded);

        // 入口负责区分连接代次、通道和消息类型。实时帧、补帧和服务端进度有不同用途，进度通知不能当作一帧命令执行。
        /// <summary>检查代次、逻辑包头和真实通道。恢复期间帧与进度需送到恢复流程，不能提前驱动旧世界。</summary>
        public bool Receive(ArraySegment<byte> packet, bool reliable, double now = double.NaN)
        {
            ReadOnlySpan<byte> bytes = packet.AsSpan();
            if (bytes.Length > RealtimeFrameWire.PacketLimit || !PacketHeader.TryRead(bytes, 1, out var header) ||
                header.ConnectionGeneration != generation || header.Flags !=
                    (reliable ? PacketFlags.ReliableOrdered : PacketFlags.UnreliableSequenced))
                return false;

            var payload = bytes.Slice(PacketHeader.ByteSize);
            if (header.MessageType == RealtimeInputWire.RecoveryRuling)
            {
                // 普通裁定缓存只按玩家和序号去重，不能挡住完整原文的核实结果。
                var pending = Driver.PendingInputs;
                if (!reliable || pending == null || !RealtimeInputWire.TryReadRecoveryRuling(payload, out var evidence, out var original) ||
                    !pending.RequiresEvidence(original.Sequence) || !pending.ApplyVerifiedFeedback(original, evidence))
                    return false;
                if (evidence.Disposition == InputDisposition.HistoryUnavailable)
                    inputHistoryUnavailable.Invoke(evidence);
                return true;
            }
            if (header.MessageType == RealtimeInputWire.Ruling)
            {
                if (!reliable || !RealtimeInputWire.TryReadRuling(payload, out var ruling) || !Driver.ApplyInputRuling(ruling))
                    return false;
                if (ruling.Disposition == InputDisposition.HistoryUnavailable)
                    inputHistoryUnavailable.Invoke(ruling);
                return true;
            }

            if (header.MessageType == RealtimeFrameWire.Progress && reliable &&
                RealtimeFrameWire.TryReadProgress(payload, out uint latestSealed, out double sealTime))
            {
                Driver.ObserveProgress(latestSealed, sealTime);
                if (recovery != null) RecoveryProgress?.Invoke(latestSealed);
                return true;
            }
            if (header.MessageType == RealtimeFrameWire.RepairUnavailable && reliable &&
                RealtimeFrameWire.TryReadRepair(payload, out uint unavailableStep))
            {
                if (recovery != null) MissingHistory?.Invoke(unavailableStep);
                else if (unavailableStep == (ulong)Driver.ConfirmedStep + (uint)Driver.BufferedSteps + 1)
                    Driver.RequestSnapshot();
                return true;
            }
            if (header.MessageType != RealtimeFrameWire.Frame ||
                !RealtimeFrameWire.TryReadFrame(payload, decode, out uint step, out int count) ||
                (!reliable && sequence.EvaluateAndAdvance(header.TransportSequence) != SeqDecision.Accept))
                return false;

            if (!reliable)
                ObserveRealtimeArrival(step, now);
            var commands = decode.AsSpan(0, count);
            if (recovery == null)
                return Driver.ReceiveFrame(step, commands);
            return !double.IsNaN(now) && !double.IsInfinity(now) &&
                recovery.Buffer(step, commands, now);
        }

        // 安装快照后重新建立实时包基线。逻辑步号仍由确认世界检查，迟到帧不能覆盖已安装状态。
        private void ResetTransportSequence()
        {
            sequence.ResetBaseline();
            lastRealtimeStep = 0;
            lastRealtimeArrival = double.NegativeInfinity;
            JitterP95Seconds = 0;
            jitterCount = jitterCursor = 0;
        }

        // 用实时帧的到达间隔估算抖动，给客户端缓冲控制器提供输入。
        private void ObserveRealtimeArrival(uint step, double now)
        {
            if (double.IsNaN(now) || double.IsInfinity(now) || step <= lastRealtimeStep || now < lastRealtimeArrival)
                return;
            if (lastRealtimeStep != 0)
            {
                arrivalJitter[jitterCursor] = Math.Abs(now - lastRealtimeArrival - (step - lastRealtimeStep) * fixedStep);
                jitterCursor = (jitterCursor + 1) % arrivalJitter.Length;
                jitterCount = Math.Min(jitterCount + 1, arrivalJitter.Length);
                Array.Copy(arrivalJitter, rankedJitter, jitterCount);
                // A short fixed window keeps the percentile bounded without per-packet allocations.
                for (int i = 1; i < jitterCount; i++)
                {
                    double sample = rankedJitter[i];
                    int j = i;
                    while (j > 0 && rankedJitter[j - 1] > sample)
                    {
                        rankedJitter[j] = rankedJitter[j - 1];
                        j--;
                    }
                    rankedJitter[j] = sample;
                }
                JitterP95Seconds = rankedJitter[(jitterCount * 95 + 99) / 100 - 1];
            }
            lastRealtimeStep = step;
            lastRealtimeArrival = now;
        }

        internal long RepairRequests { get; private set; }

        internal bool SendRepairRange(uint fromStep, uint toStep)
        {
            RepairRequests++;
            int size = RealtimeFrameWire.WriteRepairRange(repairPacket, generation, fromStep, toStep);
            return send(new ArraySegment<byte>(repairPacket, 0, size), true);
        }
    }
}
