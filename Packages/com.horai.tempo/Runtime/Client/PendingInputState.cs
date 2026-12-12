#nullable enable
using System;
using System.Collections.Generic;
using System.IO;
using System.Security.Cryptography;
using System.Text;
using System.Threading.Tasks;

namespace Horai
{
    public sealed partial class PendingInputManager
    {
        // 只有写文件在后台执行。镜像不可变，完整的新版本覆盖排队的中间版本。
        // 工作线程不持有客户端锁，不操作传输、业务事件或 Unity 对象。
        internal sealed class BackgroundWriter
        {
            private readonly object gate = new object();
            private readonly Action<byte[]> write;
            private byte[]? next;
            private Task worker = Task.CompletedTask;
            private long issued, durable;
            private bool running;
            private Exception? error;

            internal BackgroundWriter(Action<byte[]> write) { this.write = write; }
            internal Task Flush() { lock (gate) return worker; }
            internal long Durable { get { lock(gate) return durable; } }
            internal Exception? Error { get { lock(gate) return error; } }
            internal long Issued => issued; // 只由驱动线程读取

            // 保留正在写入的版本，并让最新完整镜像替换尚未开写的版本。每个请求仍按自己的版本等待发布。
            internal void Schedule(byte[] image)
            {
                lock (gate)
                {
                    if (error != null) throw new InvalidOperationException("Journal unavailable",error);
                    issued = checked(issued+1);
                    next = image;
                    if (running) return;
                    running = true;
                    worker = Task.Run(Drain);
                }
            }

            private void Drain()
            {
                try
                {
                    while (true)
                    {
                        byte[] image;
                        long version;
                        lock (gate)
                        {
                            if (next == null) { running=false; return; }
                            image=next;
                            next=null;
                            version=issued;
                        }
                        write(image);
                        lock (gate) durable=version;
                    }
                }
                catch (Exception failure)
                {
                    lock (gate) { error=failure; next=null; running=false; }
                    throw;
                }
            }
        }

        internal BackgroundWriter? Writer;
        internal Func<ushort>? Generation;
        private readonly Queue<(long Version,Action Publish)> deferred = new Queue<(long,Action)>();
        internal int VisibleResults;
        private int heldAcks;
        private void Defer(Action publish) => deferred.Enqueue((Writer!.Issued,publish));

        // 在驱动线程按顺序发布已落盘的操作。工作线程只写数据，不直接触发发送和业务回调。
        private void PublishDurable()
        {
            if (Writer == null || disposed || JournalError != null) return;
            long through=Writer.Durable;
            while (!disposed && deferred.Count>0 && deferred.Peek().Version<=through)
            {
                if (Writer.Error is Exception failure)
                {
                    JournalError=failure;
                    TraceEvent?.Invoke(HoraiTraceKind.StorageFailed,0,InputDisposition.Unknown);
                    return;
                }
                deferred.Dequeue().Publish();
            }
            if (Writer.Error is Exception error)
            {
                JournalError=error;
                TraceEvent?.Invoke(HoraiTraceKind.StorageFailed,0,InputDisposition.Unknown);
            }
        }

        // 每个输入最多等待一个发送屏障及一个完成屏障。迟到的提交不得穿越代次。
        private void DeferSend(int index, bool first, bool submit)
        {
            entries[index].Waiting=true;
            var input=entries[index].Original;
            var generation=Generation!();
            Defer(() =>
            {
                ref var entry=ref entries[index];
                // 排队期间原请求可能已经结束，槽位也可能已分给另一条输入。先核对身份再修改等待标志。
                if (entry.Original.Sequence!=input.Sequence) return;
                entry.Waiting=false;
                if (first) TraceEvent?.Invoke(HoraiTraceKind.Persisted,input.Sequence,InputDisposition.Unknown);
                if (Generation!()!=generation || !transport.IsOnline) { entry.QueryOnly=true; return; }
                if (entry.Deadline<=now) return;
                entry.Next=now+retrySeconds;
                if (!first) TraceEvent?.Invoke(HoraiTraceKind.Retry,input.Sequence,InputDisposition.Unknown);
                if (submit && !entry.QueryOnly && !(latestStep>=input.ExpireStep))
                {
                    bool sent=transport.Submit(input);
                    TraceEvent?.Invoke(sent ? HoraiTraceKind.Sent : HoraiTraceKind.SendFailed,input.Sequence,InputDisposition.Unknown);
                }
                else if (transport is IVerifiedInputTransport verified && verified.SupportsVerifiedQueries)
                    verified.Query(input);
                else transport.Query(input.Sequence);
            });
        }

        private uint? latestStep;
        private const int StateVersion = 1, HeaderBytes = 20, EntryBytes = 46, DigestBytes = 32;
        private const byte NoRuling = 255;
        private static readonly Encoding MatchEncoding = new UTF8Encoding(false, true);
        private bool started;
        // v2 将未确认结果和待定请求放入同一个原子镜像，二者共用容量，积压时拒绝新输入。
        internal List<(RealtimeInputRequest Input, InputRuling Ruling)>? results;
        private string? cachedId;
        private byte[] cachedDomain = Array.Empty<byte>();
        private int confirming;

        // 只接受完整队首前缀。先写不含前缀的新镜像，成功后才修改内存队列。
        internal bool AcknowledgeBatch(ReadOnlySpan<uint> sequences)
        {
            if (disposed || saving || JournalError != null || results == null ||
                sequences.IsEmpty || sequences.Length > results.Count) return false;
            for (int i=0;i<sequences.Length;i++)
                if (results[i].Input.Sequence != sequences[i]) return false;
            if (Writer != null && sequences.Length>VisibleResults) return false;
            confirming = sequences.Length;
            try
            {
                if (!Checkpoint()) return false;
                results.RemoveRange(0,confirming);
                if (Writer != null)
                {
                    uint[] ids=sequences.ToArray();
                    VisibleResults-=ids.Length;
                    heldAcks+=ids.Length;
                    Defer(() =>
                    {
                        heldAcks-=ids.Length;
                        foreach (uint seq in ids) TraceEvent?.Invoke(HoraiTraceKind.Acknowledged,seq,InputDisposition.Unknown);
                    });
                    return true;
                }
                foreach (uint sequence in sequences)
                    TraceEvent?.Invoke(HoraiTraceKind.Acknowledged,sequence,InputDisposition.Unknown);
                return true;
            }
            finally { confirming = 0; }
        }

        internal bool Acknowledge(uint sequence)
        {
            if (disposed || saving || JournalError != null || results == null || results.Count == 0 ||
                results[0].Input.Sequence != sequence) return false;
            var item = results[0];
            results.RemoveAt(0);
            if (Checkpoint())
            {
                TraceEvent?.Invoke(HoraiTraceKind.Acknowledged,sequence,item.Ruling.Disposition);
                return true;
            }
            if (!disposed) results.Insert(0, item);
            return false;
        }

        /// <summary>保存当前序号水位与未决输入。宿主负责原子落盘，摘要只检测意外损坏。</summary>
        public byte[] ExportState(string matchId, double seconds)
        {
            if (disposed) throw new ObjectDisposedException(nameof(PendingInputManager));
            if (string.IsNullOrWhiteSpace(matchId)) throw new ArgumentException(nameof(matchId));
            if (cachedId != matchId)
            {
                cachedDomain = MatchEncoding.GetBytes(matchId);
                cachedId = matchId;
            }
            byte[] match = cachedDomain;
            Advance(seconds);
            // 保存回调可长期持有镜像，不复用对外数组。直接写入最终长度，保留 v1/v2 编码。
            var image = new byte[checked(HeaderBytes + match.Length + PendingCount * EntryBytes +
                ((results?.Count ?? 0)-confirming)*25 + DigestBytes)];
            using var stream = new MemoryStream(image);
            using var writer = new BinaryWriter(stream);
            writer.Write(results == null ? StateVersion : 2);
            writer.Write(match.Length);
            writer.Write(match);
            writer.Write(actor);
            writer.Write(allocated);
            writer.Write(PendingCount);
            foreach (var entry in entries)
            {
                var input = entry.Original;
                if (input.Sequence == 0) continue;
                writer.Write(input.Sequence);
                writer.Write(input.SubmitStep);
                writer.Write(input.ExpireStep);
                writer.Write(input.Action);
                writer.Write(input.Argument);
                writer.Write(entry.Known.HasValue ? (byte)entry.Known.Value.Disposition : NoRuling);
                writer.Write((entry.Known?.ExecutionStep ?? 0u) | (entry.Known?.RetryFromStep ?? 0u));
                writer.Write(entry.QueryOnly);
                writer.Write(Math.Clamp(entry.Deadline - now, 0, timeoutSeconds));
                writer.Write(Math.Clamp(entry.Next - now, 0, retrySeconds));
                writer.Write(maxRetries - entry.Retries);
            }
            if (results != null)
            {
                for (int i=confirming;i<results.Count;i++)
                {
                    var item = results[i];
                    writer.Write(item.Input.Sequence);
                    writer.Write(item.Input.SubmitStep);
                    writer.Write(item.Input.ExpireStep);
                    writer.Write(item.Input.Action);
                    writer.Write(item.Input.Argument);
                    writer.Write((byte)item.Ruling.Disposition);
                    writer.Write(item.Ruling.ExecutionStep);
                }
            }
            using var hash = SHA256.Create();
            if (stream.Position != image.Length-DigestBytes) throw new InvalidDataException();
            writer.Write(hash.ComputeHash(image,0,(int)stream.Position));
            return image;
        }

        /// <summary>仅在首次分配或提交前恢复。以新时钟续算剩余时间，所有旧请求只查询。</summary>
        public bool TryRestoreState(string matchId, ReadOnlySpan<byte> state, double seconds)
        {
            if (disposed || started || string.IsNullOrWhiteSpace(matchId) ||
                !(seconds >= now) || double.IsInfinity(seconds)) return false;
            byte[] match;
            try { match = MatchEncoding.GetBytes(matchId); }
            catch (EncoderFallbackException) { return false; }
            long size = state.Length - (long)HeaderBytes - DigestBytes - match.Length;
            if (size < 0 || size > (long)EntryBytes * entries.Length) return false;
            byte[] body = state.Slice(0, state.Length - DigestBytes).ToArray();
            using var hash = SHA256.Create();
            if (!state.Slice(body.Length).SequenceEqual(hash.ComputeHash(body))) return false;
            using var reader = new BinaryReader(new MemoryStream(body));
            int version = reader.ReadInt32();
            if ((version != StateVersion && (version != 2 || results == null)) || reader.ReadInt32() != match.Length ||
                !match.AsSpan().SequenceEqual(reader.ReadBytes(match.Length)) || reader.ReadInt32() != actor)
                return false;
            uint high = reader.ReadUInt32();
            int count = reader.ReadInt32();
            long extra = size - (long)count * EntryBytes;
            if (high < allocated || count < 0 || extra < 0 || extra % 25 != 0 ||
                (version == StateVersion && extra != 0) || count + extra / 25 > entries.Length) return false;
            var seen = new HashSet<uint>();
            var restored = new Entry[count];
            for (int i = 0; i < count; i++)
            {
                var input = new RealtimeInputRequest(reader.ReadUInt32(), reader.ReadUInt32(),
                    reader.ReadUInt32(), reader.ReadInt32(), reader.ReadInt32());
                byte reason = reader.ReadByte();
                uint step = reader.ReadUInt32();
                byte queryOnly = reader.ReadByte();
                double remaining = reader.ReadDouble(), delay = reader.ReadDouble();
                int retriesLeft = reader.ReadInt32();
                if (input.Sequence == 0 || input.Sequence > high || !seen.Add(input.Sequence) ||
                    input.SubmitStep == 0 || input.ExpireStep < input.SubmitStep || queryOnly > 1 ||
                    !(remaining >= 0 && remaining <= timeoutSeconds && delay >= 0 && delay <= retrySeconds) ||
                    retriesLeft < 0 || retriesLeft > maxRetries || double.IsInfinity(seconds + remaining) ||
                    double.IsInfinity(seconds + delay)) return false;

                var known = new InputRuling(actor, input.Sequence, (InputDisposition)reason, step);
                bool valid = known.Disposition switch
                {
                    (InputDisposition)NoRuling => step == 0,
                    InputDisposition.NeedsQuery => queryOnly == 1 && step == 0,
                    InputDisposition.Queued or InputDisposition.Unknown or InputDisposition.HistoryUnavailable
                        => queryOnly == 1 && RealtimeInputWire.IsValid(known),
                    InputDisposition.FrameCapacity or InputDisposition.ActorRateLimited or
                        InputDisposition.Capacity or InputDisposition.AheadOfWindow => RealtimeInputWire.IsValid(known),
                    _ => false
                };
                if (!valid) return false;
                restored[i] = new Entry
                {
                    Original = input, Known = reason == NoRuling ? null : known, QueryOnly = true,
                    Deadline = seconds + remaining, Next = seconds + delay, Retries = maxRetries - retriesLeft
                };
            }
            if (extra != 0)
            {
                var recovered = new List<(RealtimeInputRequest, InputRuling)>();
                for (long i = 0; i < extra; i += 25)
                {
                    var input = new RealtimeInputRequest(reader.ReadUInt32(), reader.ReadUInt32(),
                        reader.ReadUInt32(), reader.ReadInt32(), reader.ReadInt32());
                    var ruling = new InputRuling(actor, input.Sequence, (InputDisposition)reader.ReadByte(), reader.ReadUInt32());
                    if (input.Sequence == 0 || input.Sequence > high || !seen.Add(input.Sequence) ||
                        input.SubmitStep == 0 || input.ExpireStep < input.SubmitStep ||
                        (ruling.Disposition == InputDisposition.NeedsQuery ? ruling.ExecutionStep != 0 :
                         !RealtimeInputWire.IsValid(ruling) || ruling.Disposition is not
                         (InputDisposition.Applied or InputDisposition.Covered or InputDisposition.Rejected or
                          InputDisposition.SequenceConflict or InputDisposition.Expired or InputDisposition.MatchCapacityExhausted)))
                        return false;
                    recovered.Add((input, ruling));
                }
                results!.AddRange(recovered);
            }
            restored.CopyTo(entries, 0);
            for (int i = 0; i < count; i++) slots.Add(entries[i].Original.Sequence, i);
            firstCandidate = count;
            PendingCount = count;
            restoredThrough = high;
            RestoreWatermark(high);
            now = seconds;
            started = true;
            return true;
        }
    }
}
