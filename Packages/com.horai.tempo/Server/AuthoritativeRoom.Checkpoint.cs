using System;
using System.Collections.Generic;
using System.IO;
using System.Security.Cryptography;

namespace Horai.Server
{
    public sealed partial class AuthoritativeRoom
    {
        private const int CheckpointMagic = 0x4D4F5248; // HROM, little endian
        private const int CheckpointVersion = 1;
        private const int DigestBytes = 32;
        // Frame capacity alone can cause a large allocation even for an empty checkpoint.
        private const int MaxCheckpointFrameCapacity = 1 << 20;

        /// <summary>保存单写者房间状态，包含尚未封帧的输入。摘要仅用于检测损坏。</summary>
        public byte[] ExportCheckpoint()
        {
            if (pending.Length > MaxCheckpointFrameCapacity)
                throw new InvalidOperationException("Checkpoint frame capacity exceeds 1048576 commands.");
            using var stream = new MemoryStream();
            using var writer = new BinaryWriter(stream);
            writer.Write(CheckpointMagic);
            writer.Write(CheckpointVersion);
            writer.Write(actorCount);
            writer.Write(pending.Length);
            writer.Write(matchCommandLimit);
            writer.Write(commandsPerActorPerStep);
            writer.Write(maxLeadSteps);
            writer.Write(SealedStep);
            writer.Write(AdmittedCommands);
            writer.Write(count);
            var sequences = new List<uint>();
            for (int actor = 0; actor < actorCount; actor++)
            {
                // 最高序号只能标出窗口右端。还要保存位图，接管后才能区分乱序到达的新请求和已处理过的重发。
                uint high = highestSequence[actor];
                writer.Write(high);
                foreach (ulong word in dedupBits[actor]) writer.Write(word);
                // Evicted slots cannot be queried again. Dictionary enumeration order is not stable.
                sequences.Clear();
                if (tracked[actor] != null)
                    foreach (var record in tracked[actor].Values)
                        if (high - record.Sequence < DeduplicationWindow) sequences.Add(record.Sequence);
                // 用序号固定写入顺序，让内容相同的记录生成相同字节和摘要。
                sequences.Sort();
                writer.Write(sequences.Count);
                foreach (uint sequence in sequences)
                {
                    var record = tracked[actor][Slot(sequence)];
                    writer.Write(sequence);
                    writer.Write(record.submitStep);
                    writer.Write(record.expireStep);
                    writer.Write(record.action);
                    writer.Write(record.argument);
                    writer.Write((byte)record.Decision.Status);
                    writer.Write(record.Decision.ExecutionStep);
                }
            }
            for (int i = 0; i < count; i++)
            {
                var command = pending[i];
                writer.Write(command.Actor);
                writer.Write(command.Sequence);
                writer.Write(command.Action);
                writer.Write(command.Argument);
            }
            using var hash = SHA256.Create();
            writer.Write(hash.ComputeHash(stream.GetBuffer(), 0, (int)stream.Length));
            return stream.ToArray();
        }

        private static void RequireCheckpoint(bool valid)
        {
            if (!valid) throw new InvalidDataException("Invalid authoritative room checkpoint.");
        }

        /// <summary>从可信存储恢复独立房间，拒绝未知版本、损坏或不一致的状态。</summary>
        public static AuthoritativeRoom RestoreCheckpoint(ReadOnlySpan<byte> data)
        {
            const int headerBytes = 40, actorBytes = 8 + BitmapWords * 8, entryBytes = 25;
            RequireCheckpoint(data.Length >= headerBytes + DigestBytes);
            byte[] body = data.Slice(0, data.Length - DigestBytes).ToArray();
            using var hash = SHA256.Create();
            RequireCheckpoint(data.Slice(body.Length).SequenceEqual(hash.ComputeHash(body)));
            using var reader = new BinaryReader(new MemoryStream(body));
            RequireCheckpoint(reader.ReadInt32() == CheckpointMagic && reader.ReadInt32() == CheckpointVersion);
            int actors = reader.ReadInt32(), capacity = reader.ReadInt32(), limit = reader.ReadInt32();
            int rate = reader.ReadInt32(), lead = reader.ReadInt32();
            uint step = reader.ReadUInt32();
            int admitted = reader.ReadInt32(), pendingCount = reader.ReadInt32();
            long historyBytes = body.Length - headerBytes - (long)actors * actorBytes - 16L * pendingCount;
            RequireCheckpoint(actors > 0 && capacity > 0 && capacity <= MaxCheckpointFrameCapacity &&
                limit > 0 && rate > 0 && lead >= 0 && pendingCount >= 0 && pendingCount <= capacity &&
                admitted >= pendingCount && admitted <= limit && (step < uint.MaxValue || pendingCount == 0) &&
                (ulong)(admitted - pendingCount) <= (ulong)step * (ulong)capacity &&
                historyBytes >= 0 && historyBytes % entryBytes == 0);

            var room = new AuthoritativeRoom(actors, capacity, limit, rate, lead)
                { SealedStep = step, AdmittedCommands = admitted, count = pendingCount };
            int queued = 0, applied = 0;
            for (int actor = 0; actor < actors; actor++)
            {
                uint high = room.highestSequence[actor] = reader.ReadUInt32();
                for (int i = 0; i < BitmapWords; i++)
                    room.dedupBits[actor][i] = reader.ReadUInt64();
                RequireCheckpoint(high == 0 ? Array.TrueForAll(room.dedupBits[actor], word => word == 0)
                    : room.SequenceUnavailable(actor, high));
                int records = reader.ReadInt32();
                RequireCheckpoint(records >= 0 && records <= DeduplicationWindow && records * entryBytes <= historyBytes);
                historyBytes -= records * entryBytes;
                uint previous = 0;
                for (int i = 0; i < records; i++)
                {
                    uint sequence = reader.ReadUInt32(), submit = reader.ReadUInt32(), expire = reader.ReadUInt32();
                    int action = reader.ReadInt32(), argument = reader.ReadInt32();
                    var status = (RoomCommandStatus)reader.ReadByte();
                    uint execution = reader.ReadUInt32();
                    RequireCheckpoint(sequence > previous && sequence <= high && high - sequence < DeduplicationWindow &&
                        room.SequenceUnavailable(actor, sequence) && submit > 0 && expire >= submit);
                    previous = sequence;
                    if (status == RoomCommandStatus.Expired)
                        RequireCheckpoint(execution == 0 && expire <= step);
                    else
                    {
                        RequireCheckpoint(execution > 0 && execution <= expire && submit <= (ulong)execution + (uint)lead);
                        if (status == RoomCommandStatus.Queued)
                        {
                            RequireCheckpoint(execution == (ulong)step + 1);
                            queued++;
                        }
                        else
                        {
                            RequireCheckpoint(status == RoomCommandStatus.Applied && execution <= step);
                            applied++;
                        }
                    }
                    room.StoreRecord(actor, new CommandRecord(sequence, submit, expire, action, argument,
                        new RoomCommandDecision(status, execution)));
                }
            }
            RequireCheckpoint(historyBytes == 0 && applied <= admitted - pendingCount);
            // Rebuild per-actor counts from the ordered batch, including legacy and evicted inputs.
            var seen = new HashSet<(int, uint)>();
            for (int i = 0; i < pendingCount; i++)
            {
                int actor = reader.ReadInt32();
                uint sequence = reader.ReadUInt32();
                int action = reader.ReadInt32(), argument = reader.ReadInt32();
                RequireCheckpoint(room.ValidActor(actor) && sequence > 0 && room.SequenceUnavailable(actor, sequence) &&
                    seen.Add((actor, sequence)) && ++room.actorCommands[actor] <= rate);
                if (room.TryGetRecord(actor, sequence, out var record))
                {
                    RequireCheckpoint(record.Decision.Status == RoomCommandStatus.Queued &&
                        action == record.action && argument == record.argument);
                    queued--;
                }
                room.pending[i] = new OrderedCommand(actor, sequence, action, argument);
            }
            RequireCheckpoint(queued == 0);
            return room;
        }
    }
}
