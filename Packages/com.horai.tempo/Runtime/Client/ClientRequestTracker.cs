using System;
using System.Collections.Generic;

namespace Horai
{
    public sealed class ClientRequestTracker
    {
        private readonly Dictionary<uint, Pending> pending;
        private readonly int capacity, attemptLimit;
        private readonly double retryDelay;
        private readonly byte[] reusableBytes;
        private readonly bool[] occupied;
        private readonly uint[] coveredAwaitingReceipt;
        private int coveredCursor;

        public int PendingCount => pending.Count;

        public ClientRequestTracker(int capacity, int attemptLimit, double retryDelay, bool reusePayloadStorage = false)
        {
            if (capacity < 1 || attemptLimit < 1 || !(retryDelay > 0) || double.IsInfinity(retryDelay))
                throw new ArgumentOutOfRangeException(nameof(capacity));
            this.capacity = capacity;
            this.attemptLimit = attemptLimit;
            this.retryDelay = retryDelay;
            pending = new Dictionary<uint, Pending>(capacity);
            coveredAwaitingReceipt = new uint[Math.Max(64, capacity)];
            reusableBytes = reusePayloadStorage ? new byte[checked(capacity * PacketHeader.MaxPayloadBytes)] : Array.Empty<byte>();
            occupied = reusePayloadStorage ? new bool[capacity] : Array.Empty<bool>();
        }

        // 首次提交时保存原命令和序号。重试要沿用两者，服务端才能辨认这是同一次操作。
        /// <summary>序号为零、请求仍在跟踪、命令长度无效或容量已满时返回 false。</summary>
        public bool TryTrack(uint sequence, ReadOnlySpan<byte> command, double now)
        {
            if (sequence == 0 || command.Length == 0 || command.Length > PacketHeader.MaxPayloadBytes ||
                pending.Count == capacity || pending.ContainsKey(sequence) || Array.IndexOf(coveredAwaitingReceipt, sequence) >= 0)
                return false;

            int slot = -1;
            ReadOnlyMemory<byte> saved;
            if (occupied.Length == 0)
                saved = command.ToArray();
            else
            {
                slot = Array.IndexOf(occupied, false);
                occupied[slot] = true;
                var buffer = reusableBytes.AsMemory(slot * PacketHeader.MaxPayloadBytes, command.Length);
                command.CopyTo(buffer.Span);
                saved = buffer;
            }
            pending.Add(sequence, new Pending(saved, slot, now + retryDelay));
            return true;
        }

        // After Queue, pause retransmission for the receipt wait; retry the original if the result is lost.
        // 收到排队回执后延后重发，继续保留请求直到最终裁定。排队本身不能触发扣费或确认命中。
        public void MarkQueued(uint sequence, double now)
        {
            if (!pending.TryGetValue(sequence, out var entry))
                return;
            entry.NextAttempt = now + retryDelay;
            pending[sequence] = entry;
        }

        public bool Settle(uint sequence)
        {
            if (!pending.TryGetValue(sequence, out var entry))
                return false;
            if (entry.Slot >= 0)
                occupied[entry.Slot] = false;
            return pending.Remove(sequence);
        }

        // Coverage ends borrowing and retransmission immediately. Keep only recent identities so
        // the first delayed receipt can still be acknowledged, without retaining its payload.
        public void MarkCovered(uint sequence)
        {
            if (!Settle(sequence))
                return;
            coveredAwaitingReceipt[coveredCursor] = sequence;
            coveredCursor = (coveredCursor + 1) % coveredAwaitingReceipt.Length;
        }

        /// <summary>处理权威视图先到、私人回执后到的情况。已被视图覆盖的操作不应重新生成预测对象。</summary>
        public bool TryConsumeCoveredReceipt(uint sequence)
        {
            int index = sequence == 0 ? -1 : Array.IndexOf(coveredAwaitingReceipt, sequence);
            if (index < 0)
                return false;
            coveredAwaitingReceipt[index] = 0;
            return true;
        }

        // In reusable-storage mode the returned bytes are borrowed until Settle or MarkCovered.
        // 调用方用同一单调时钟检查重试期限；复用存储时，结清请求后不能再引用返回的命令内存。
        /// <summary>到期后返回原始字节供可靠补发。重试次数耗尽时请求恢复，不能直接认定操作失败。</summary>
        public RetryDecision Poll(uint sequence, double now, out ReadOnlyMemory<byte> command)
        {
            command = default;
            if (!pending.TryGetValue(sequence, out var entry) || now < entry.NextAttempt)
                return RetryDecision.Wait;
            if (entry.Attempts >= attemptLimit)
                return RetryDecision.RequireResume;

            command = entry.Command;
            entry.Attempts++;
            entry.NextAttempt = now + retryDelay;
            pending[sequence] = entry;
            return RetryDecision.SendOriginalReliably;
        }

        private struct Pending
        {
            public readonly ReadOnlyMemory<byte> Command;
            public readonly int Slot;
            public int Attempts;
            public double NextAttempt;

            public Pending(ReadOnlyMemory<byte> command, int slot, double nextAttempt)
            {
                Command = command;
                Slot = slot;
                Attempts = 0;
                NextAttempt = nextAttempt;
            }
        }
    }

    public enum RetryDecision
    {
        Wait,
        SendOriginalReliably,
        RequireResume
    }
}
