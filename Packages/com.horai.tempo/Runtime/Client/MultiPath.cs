using System;

namespace Horai
{
    // 路径在返回前消费或复制数据。队列满、断链时返回 false，不在发送线程等待。
    public interface IDatagramPath
    {
        bool TrySend(ReadOnlySpan<byte> payload);
    }

    [Flags]
    public enum SentPaths { None = 0, Primary = 1, Auxiliary = 2 }

    public static class MultiPath
    {
        // 序号由调用方一次编码到负载内。各链路独立认证，副本共享逻辑身份。
        public static SentPaths Send(ReadOnlySpan<byte> packet, IDatagramPath primary,
            IDatagramPath auxiliary = null)
        {
            if (primary == null) throw new ArgumentNullException(nameof(primary));
            var sent = primary.TrySend(packet) ? SentPaths.Primary : SentPaths.None;
            if (auxiliary != null && !ReferenceEquals(primary, auxiliary) && auxiliary.TrySend(packet))
                sent |= SentPaths.Auxiliary;
            return sent;
        }
    }

    // 每个已认证的会话代次、席位、流各持有一份。序号从 1 开始，不回绕。
    // Latest 是最高已见序号，不代表此前所有独立事件已执行。
    public struct DeliveryWindow
    {
        public uint Latest { get; private set; }
        private ulong bits;

        public SeqDecision Accept(uint sequence, bool allowLate)
        {
            if (sequence == 0) return SeqDecision.DropStaleOrOutOfOrder;
            if (sequence > Latest)
            {
                uint shift = sequence - Latest;
                bits = shift >= 64 ? 1UL : (bits << (int)shift) | 1UL;
                Latest = sequence;
                return SeqDecision.Accept;
            }
            uint age = Latest - sequence;
            if (age >= 64) return SeqDecision.DropStaleOrOutOfOrder;
            ulong mask = 1UL << (int)age;
            if ((bits & mask) != 0) return SeqDecision.DropDuplicate;
            if (!allowLate) return SeqDecision.DropStaleOrOutOfOrder;
            bits |= mask;
            return SeqDecision.Accept;
        }
    }
}
