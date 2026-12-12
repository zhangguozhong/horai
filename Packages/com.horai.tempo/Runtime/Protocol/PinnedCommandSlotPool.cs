using System;

namespace Horai
{
    public sealed class PinnedCommandSlotPool
    {
        public readonly struct Handle
        {
            internal readonly PinnedCommandSlotPool Owner;
            internal readonly int Index;
            internal readonly ulong Generation;

            internal Handle(PinnedCommandSlotPool owner, int index, ulong generation)
            {
                Owner = owner;
                Index = index;
                Generation = generation;
            }
        }

        private readonly byte[] bytes;
        private readonly int[] sizes;
        private readonly ulong[] generations;
        private readonly int[] references;
        private readonly int slotSize;
        private int cursor;

        public PinnedCommandSlotPool(int capacity, int slotSize)
        {
            if (capacity < 1 || slotSize < 1)
                throw new ArgumentOutOfRangeException(capacity < 1 ? nameof(capacity) : nameof(slotSize));

            this.slotSize = slotSize;
            bytes = new byte[checked(capacity * slotSize)];
            sizes = new int[capacity];
            generations = new ulong[capacity];
            references = new int[capacity];
        }

        // 句柄关联槽位与本次租用的代次。调用方持有引用期间槽位不能重用，归还后旧句柄也不能读到下一条命令。
        public bool TryRent(ReadOnlySpan<byte> payload, out Handle handle)
        {
            handle = default;
            if (payload.Length > slotSize)
                return false;

            for (int i = 0; i < references.Length; i++)
            {
                int slot = cursor;
                cursor = (cursor + 1) % references.Length;
                if (references[slot] != 0 || generations[slot] == ulong.MaxValue)
                    continue;

                payload.CopyTo(bytes.AsSpan(slot * slotSize, slotSize));
                sizes[slot] = payload.Length;
                references[slot] = 1;
                handle = new Handle(this, slot, ++generations[slot]);
                return true;
            }
            return false;
        }

        /// <summary>让另一个消费者共享同一条命令。成功增加引用后，每个持有者都要单独归还一次。</summary>
        public void Retain(Handle handle)
        {
            int slot = Validate(handle);
            references[slot] = checked(references[slot] + 1);
        }

        /// <summary>读取仍在租用的槽位。不要在释放句柄后继续使用这个视图。</summary>
        public ReadOnlySpan<byte> Read(Handle handle)
        {
            int slot = Validate(handle);
            return bytes.AsSpan(slot * slotSize, sizes[slot]);
        }

        /// <summary>归还一次引用。最后一份引用归还后，槽位可被下一条命令覆盖。</summary>
        public void Release(Handle handle) => references[Validate(handle)]--;

        private int Validate(Handle handle)
        {
            if (handle.Owner != this || references[handle.Index] == 0 ||
                generations[handle.Index] != handle.Generation)
                throw new InvalidOperationException("Payload handle is not live.");

            return handle.Index;
        }
    }
}
