#nullable enable
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Horai
{
    /// <summary>
    /// 多个会话共用同一个实例。名额从请求元数据持续到追帧结束，退出后仍在校验的任务继续占用名额。
    /// 字节包括下载区、闲置缓存、后台仍在读取的快照与分块标记，不包括固定帧环和数组头。
    /// 默认满载立即拒绝，可开启 FIFO，由各会话 Update 轮询，沿用恢复超时。宿主可用 TrimRecoveryCache 归还闲置容量。
    /// </summary>
    public sealed class RecoveryResourceBudget
    {
        private readonly object gate = new object();
        private long bytes, rejections;
        private int active;
        private long ringBytes, starvations;
        private readonly LinkedList<byte> waiting = new LinkedList<byte>();
        private readonly Random? jitter;
        public long MaxFrameRingBytes { get; }
        public int MaxWaiters { get; }
        public double BackoffJitterSeconds { get; }
        /// <summary>已准入的帧环载荷。启用有限上限时，退出即丢弃两个数组，默认允许复用。</summary>
        public long ReservedFrameRingBytes { get { lock (gate) return ringBytes; } }
        public int WaitingRecoveries { get { lock (gate) return waiting.Count; } }
        /// <summary>排队直到恢复超时的次数。主动断开和取消不计入。</summary>
        public long Starvations { get { lock (gate) return starvations; } }

        public long MaxBytes { get; }
        public int MaxRecoveries { get; }
        /// <summary>FIFO 在请求元数据前即预留快照和至少一个分块标记。</summary>
        public long ReservedBytes { get { lock (gate) return bytes; } }
        public int ActiveRecoveries { get { lock (gate) return active; } }
        public long Rejections { get { lock (gate) return rejections; } }

        public RecoveryResourceBudget(long maxBytes, int maxRecoveries)
            : this(maxBytes, maxRecoveries, long.MaxValue) { }

        public RecoveryResourceBudget(long maxBytes, int maxRecoveries, long maxFrameRingBytes = long.MaxValue,
            int maxWaiters = 0, double backoffJitterSeconds = 0)
        {
            if (maxFrameRingBytes < 1) throw new ArgumentOutOfRangeException(nameof(maxFrameRingBytes));
            if (maxWaiters < 0) throw new ArgumentOutOfRangeException(nameof(maxWaiters));
            if (!(backoffJitterSeconds >= 0) || double.IsInfinity(backoffJitterSeconds))
                throw new ArgumentOutOfRangeException(nameof(backoffJitterSeconds));
            MaxFrameRingBytes = maxFrameRingBytes;
            MaxWaiters = maxWaiters;
            BackoffJitterSeconds = backoffJitterSeconds;
            if (backoffJitterSeconds > 0) jitter = new Random();
            if (maxBytes <= 0) throw new ArgumentOutOfRangeException(nameof(maxBytes));
            if (maxRecoveries <= 0) throw new ArgumentOutOfRangeException(nameof(maxRecoveries));
            MaxBytes = maxBytes;
            MaxRecoveries = maxRecoveries;
        }

        public RecoveryBudgetSnapshot CaptureMetrics()
        {
            lock (gate) return new RecoveryBudgetSnapshot(active, waiting.Count, bytes, ringBytes, rejections, starvations);
        }

        internal double NextJitter()
        {
            if (jitter == null) return 0;
            lock (gate) return jitter.NextDouble() * BackoffJitterSeconds;
        }

        // 先取得恢复名额再分配缓冲。排队时保留同一张票，防止每次轮询都回到队尾。
        internal bool TryEnter(long size, long payload, ref LinkedListNode<byte>? ticket)
        {
            lock (gate)
            {
                if (waiting.First == ticket && active < MaxRecoveries && size <= MaxFrameRingBytes - ringBytes &&
                    payload <= MaxBytes - bytes)
                {
                    if (ticket != null) waiting.Remove(ticket);
                    ticket = null;
                    ringBytes += size;
                    bytes += payload;
                    active++;
                    return true;
                }
                if (ticket == null)
                {
                    if (size <= MaxFrameRingBytes && payload <= MaxBytes && waiting.Count < MaxWaiters)
                        ticket = waiting.AddLast((byte)0);
                    else rejections++;
                }
                return false;
            }
        }

        internal void Cancel(LinkedListNode<byte> ticket, bool timedOut)
        {
            lock (gate)
            {
                waiting.Remove(ticket);
                if (timedOut) starvations++;
            }
        }

        internal void ReleaseRing(long size, bool leave, long payload)
        {
            lock (gate)
            {
                ringBytes -= size;
                bytes -= payload;
                if (leave) active--;
            }
        }

        internal bool TryReserve(long size)
        {
            lock (gate)
            {
                if (size > MaxBytes - bytes)
                {
                    // FIFO 的标记增量不足时，交给完整准入重排，只有无法入队才算拒绝。
                    if (MaxWaiters == 0) rejections++;
                    return false;
                }
                bytes += size;
                return true;
            }
        }

        internal void Release(long size, bool leave = false)
        {
            lock (gate)
            {
                bytes -= size;
                if (leave) active--;
            }
        }

        // 仅在未完成的校验与会话分离时注册。不捕获会话，关闭后无需再次 Update。
        // 会话放弃下载时后台校验仍可能持有数组。等读取结束再归还额度，避免其他会话提前占用这部分预算。
        internal void ReleaseAfter(Task<uint> reader, int size)
        {
            _ = reader.ContinueWith(_ => Release(size, true), CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        }
    }
}
