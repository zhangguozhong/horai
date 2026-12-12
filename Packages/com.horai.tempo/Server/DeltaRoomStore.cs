#nullable enable
using System;
using System.IO;
using System.Security.Cryptography;
using System.Buffers.Binary;

namespace Horai.Server
{
    /// <summary>读取同一事务快照。写入须在同一事务校验租约与版本、递增版本、
    /// 追加一条差分或替换基线并删除已覆盖的日志。不能提前确认。</summary>
    public interface IRoomJournal
    {
        RoomJournalRead Read(string match);
        bool TryWrite(string match, long expectedRevision, bool checkpoint, byte[] bytes);
    }

    /// <summary>多房共享并发名额。每次读取分别限制差分条数和累计参与校验的完整字节。</summary>
    public sealed class RoomReplayBudget
    {
        private readonly System.Threading.SemaphoreSlim slots;
        internal readonly int MaxTail;
        internal readonly long MaxBytes;
        public RoomReplayBudget(int concurrency, int maxTail, long maxBytes)
        {
            if (concurrency < 1 || maxTail < 0 || maxBytes < 1) throw new ArgumentOutOfRangeException();
            slots = new System.Threading.SemaphoreSlim(concurrency, concurrency);
            MaxTail = maxTail;
            MaxBytes = maxBytes;
        }
        internal bool Enter() => slots.Wait(0);
        internal void Leave() => slots.Release();
    }

    public sealed class RoomJournalRead
    {
        public long Revision { get; }
        public byte[] Checkpoint { get; }
        public byte[][] Tail { get; }
        public RoomJournalRead(long revision, byte[] checkpoint, byte[][] tail)
        {
            Revision = revision;
            Checkpoint = checkpoint;
            Tail = tail;
        }
    }

    /// <summary>一局一个单写实例，专用于 CommittedRoom 的 v1/v2 镜像。
    /// 保留变化前缀、未变尾部长度及新旧 SHA256，恢复逐条核验，不重复执行规则或外部副作用。</summary>
    public sealed class DeltaRoomStore : IRoomCheckpointStore
    {
        private const uint Magic = 0x01445248;
        private const int Digest = 32, Header = 4 + 8 + 4 + Digest;
        private readonly IRoomJournal journal;
        private readonly int interval;
        private string? owner;
        private byte[]? previous;
        private long revision;
        private bool reload;

        private readonly RoomReplayBudget? budget;
        // 记录当前持久链的重建成本，只有写入确认或完整重建成功才更新。
        private long chainBytes;
        private int tailCount;
        public long LastReplayBytes { get; private set; }
        public TimeSpan LastReplayDuration { get; private set; }
        public DeltaRoomStore(IRoomJournal journal, int interval = 32) : this(journal, interval, null) { }

        public DeltaRoomStore(IRoomJournal journal, int interval, RoomReplayBudget? budget)
        {
            this.budget = budget;
            this.journal = journal ?? throw new ArgumentNullException(nameof(journal));
            if (interval < 1) throw new ArgumentOutOfRangeException(nameof(interval));
            this.interval = interval;
        }

        // 不依赖哈希碰撞来判定相等。先跳过大块，再逐级缩小到单字节。
        // 相邻镜像末尾可能有大段相同数据。只保存变化的前段，重建时从上一版复制公共尾部。
        private static int CommonTail(ReadOnlySpan<byte> a, ReadOnlySpan<byte> b)
        {
            int n=0;
            for (int block=65536; block>0; block>>=1)
                while (block<=a.Length-n && block<=b.Length-n &&
                    a.Slice(a.Length-n-block,block).SequenceEqual(b.Slice(b.Length-n-block,block)))
                    n+=block;
            return n;
        }

        public bool TryCommit(string match, long expectedRevision, byte[] image) =>
            TryCommitOwned(match,expectedRevision,(byte[])image.Clone());

        // CommittedRoom 每次创建独立镜像，发布后不再修改。日志后端也必须只读消费。
        internal bool TryCommitOwned(string match, long expectedRevision, byte[] image)
        {
            if (reload || (owner != null && owner != match) || revision != expectedRevision) return false;
            if (image.Length <= Digest) throw new InvalidDataException();
            long next = checked(revision+1);
            byte[] record = image;
            if (budget != null && image.Length > budget.MaxBytes)
                throw new InvalidDataException("Checkpoint exceeds replay budget");
            if (previous != null && revision % interval != 0 &&
                (budget == null || (tailCount < budget.MaxTail && chainBytes <= budget.MaxBytes - image.Length)))
            {
                int keep = CommonTail(previous.AsSpan(0,previous.Length-Digest), image.AsSpan(0,image.Length-Digest));
                // 大镜像仅节省极少字节时直接压实，避免下一次恢复再做一次近全量校验。
                if (keep > Header && (image.Length < 65536 || keep - Header >= image.Length / 8))
                {
                    record = new byte[image.Length-keep+Header];
                    BinaryPrimitives.WriteUInt32LittleEndian(record,Magic);
                    BinaryPrimitives.WriteInt64LittleEndian(record.AsSpan(4),next);
                    BinaryPrimitives.WriteInt32LittleEndian(record.AsSpan(12),keep);
                    previous.AsSpan(previous.Length-Digest).CopyTo(record.AsSpan(16));
                    image.AsSpan(0,image.Length-Digest-keep).CopyTo(record.AsSpan(Header));
                    image.AsSpan(image.Length-Digest).CopyTo(record.AsSpan(record.Length-Digest));
                }
            }
            // 未知提交结果一律要求重新读取。不能用旧缓存继续拼接。
            reload = true;
            if (!journal.TryWrite(match,revision,ReferenceEquals(record,image),record)) return false;
            bool reset = ReferenceEquals(record,image);
            tailCount = reset ? 0 : tailCount + 1;
            chainBytes = reset ? image.Length : chainBytes + image.Length;
            previous = image;
            owner = match;
            revision = next;
            reload = false;
            return true;
        }

        private static void Verify(byte[] image, string match, long expected)
        {
            if (image == null || image.Length <= Digest) throw new InvalidDataException();
            int body = image.Length-Digest;
            using var sha = SHA256.Create();
            if (!image.AsSpan(body).SequenceEqual(sha.ComputeHash(image,0,body))) throw new InvalidDataException("Invalid journal digest");
            using var reader = new BinaryReader(new MemoryStream(image,0,body,false));
            uint version = reader.ReadUInt32();
            if ((version != 0x01435248 && version != 0x02435248) || reader.ReadString() != match)
                throw new InvalidDataException("Invalid journal owner");
            reader.ReadString();
            if (reader.ReadInt64()!=expected) throw new InvalidDataException("Missing journal revision");
        }

        // 按每次重建出的完整镜像累计预算。即使日志增量很小，长链重放仍会反复分配和复制。
        private void Charge(int length)
        {
            if (length > (budget?.MaxBytes ?? long.MaxValue) - LastReplayBytes)
                throw new InvalidDataException("Replay byte limit");
            LastReplayBytes += length;
        }

        public byte[] Read(string match)
        {
            if (budget != null && !budget.Enter()) throw new InvalidOperationException("Room replay busy");
            long started = System.Diagnostics.Stopwatch.GetTimestamp();
            LastReplayBytes = 0;
            try { return Rebuild(match); }
            finally
            {
                budget?.Leave();
                LastReplayDuration = TimeSpan.FromSeconds((System.Diagnostics.Stopwatch.GetTimestamp() - started)
                    / (double)System.Diagnostics.Stopwatch.Frequency);
            }
        }

        // 从完整检查点开始逐版恢复，每一步都要验证房间身份和版本，避免把断链后的镜像交给房间。
        private byte[] Rebuild(string match)
        {
            reload = true;
            var read = journal.Read(match);
            if (read == null || read.Tail == null || read.Revision <= read.Tail.Length) throw new InvalidDataException();
            if (read.Checkpoint == null || read.Tail.Length > (budget?.MaxTail ?? int.MaxValue))
                throw new InvalidDataException("Replay tail limit");
            var image = read.Checkpoint;
            Charge(image.Length);
            bool owned = false;
            long cursor = read.Revision - read.Tail.Length;
            Verify(image,match,cursor);
            foreach (var record in read.Tail)
            {
                if (record == null || record.Length < Header+Digest ||
                    BinaryPrimitives.ReadUInt32LittleEndian(record)!=Magic ||
                    BinaryPrimitives.ReadInt64LittleEndian(record.AsSpan(4))!=++cursor ||
                    !record.AsSpan(16,Digest).SequenceEqual(image.AsSpan(image.Length-Digest)))
                    throw new InvalidDataException("Broken journal chain");
                int keep=BinaryPrimitives.ReadInt32LittleEndian(record.AsSpan(12));
                if (keep<=Header || keep>image.Length-Digest || keep>int.MaxValue-record.Length+Header)
                    throw new InvalidDataException("Invalid journal span");
                int prefix=record.Length-Header-Digest;
                int length = checked(prefix+keep+Digest);
                Charge(length);
                // 首段必须脱离存储提供的基线。此后等长更新只覆盖私有副本的前缀和摘要。
                var next = owned && length == image.Length ? image : new byte[length];
                owned = true;
                record.AsSpan(Header,prefix).CopyTo(next);
                if (!ReferenceEquals(image,next))
                    image.AsSpan(image.Length-Digest-keep,keep).CopyTo(next.AsSpan(prefix));
                record.AsSpan(record.Length-Digest).CopyTo(next.AsSpan(prefix+keep));
                Verify(next,match,cursor);
                image=next;
            }
            owner=match;
            revision=cursor;
            tailCount=read.Tail.Length;
            chainBytes=LastReplayBytes;
            previous=(byte[])image.Clone();
            reload=false;
            return image;
        }
    }
}
