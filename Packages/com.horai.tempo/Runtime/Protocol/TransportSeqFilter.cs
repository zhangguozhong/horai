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

        /// <summary>切换到新的有效序列起点后才重置。普通乱序包到达时重置会让迟到包重新被接纳。</summary>
        public void ResetBaseline() => hasBaseline = false;

        // 传输序号为 16 位，可以回绕。按半个序号空间区分新旧，只在当前已鉴权连接的同一有序通道内比较。
        public SeqDecision EvaluateAndAdvance(ushort incoming)
        {
            if (hasBaseline)
            {
                // 用无符号差值跨越序号边界。例如上一包为 65535 时，收到 0 的差值为 1。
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
