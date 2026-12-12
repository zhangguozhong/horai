namespace Horai
{
    public enum SeqDecision
    {
        Accept,
        DropDuplicate,
        DropStaleOrOutOfOrder
    }

    // One instance per authenticated connection generation and sequenced channel.
    public struct TransportSeqFilter
    {
        private bool hasBaseline;
        private ushort latest;

        public void ResetBaseline() => hasBaseline = false;

        // 传输序号为 16 位，可以回绕。按半个序号空间区分新旧，只在当前已鉴权连接的同一有序通道内比较。
        public SeqDecision EvaluateAndAdvance(ushort incoming)
        {
            if (hasBaseline)
            {
                ushort difference = unchecked((ushort)(incoming - latest));
                if (difference == 0)
                    return SeqDecision.DropDuplicate;
                if (difference >= 32768)
                    return SeqDecision.DropStaleOrOutOfOrder;
            }

            hasBaseline = true;
            latest = incoming;
            return SeqDecision.Accept;
        }
    }
}
