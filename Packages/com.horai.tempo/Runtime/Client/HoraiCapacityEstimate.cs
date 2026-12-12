#nullable enable
using System;

namespace Horai
{
    /// <summary>
    /// 按当前进程指针宽度估算 Open 的数组载荷下限，另加调用方提供的规则状态。
    /// 不计对象头、可选校验采样、宿主及传输层。恢复按一份下载计算，不含尚未退出的后台读者。
    /// </summary>
    public readonly struct HoraiCapacityEstimate
    {
        private readonly int snapshotSize;
        private readonly int commandsPerFrame;
        public long AuthorityStateBytes { get; }
        public long PredictionStateBytes { get; }
        public int CommandsPerQueue { get; }
        public int LocalInputCapacity { get; }
        public int RulingCapacity { get; }
        public long ReceiveQueueBytes { get; }
        public long PredictionBufferBytes { get; }
        public long SnapshotBufferBytes { get; }
        public long ConnectionBufferBytes { get; }
        public long OpenBytes { get; }
        public long RecoveryQueueBytes { get; }
        public long RecoveryTransferBytes { get; }
        public long RecoveringBytes { get; }

        /// <summary>空闲共享预算能同时容纳的同规格下载数。未配置预算时为 null，放不下一份时为零。</summary>
        public int? SharedRecoveryCapacity { get; }

        /// <summary>单个数组载荷超过 Int32 字节范围时预警。平台实际限制可能更低。</summary>
        public bool ExceedsInt32ArrayBytes { get; }

        internal HoraiCapacityEstimate(HoraiOptions options, int snapshotBytes, int chunkCount,
            long authorityStateBytes, long predictionStateBytes)
        {
            if (snapshotBytes < 1) throw new ArgumentOutOfRangeException(nameof(snapshotBytes));
            if (chunkCount < 1 || chunkCount > snapshotBytes ||
                1 + (snapshotBytes - 1) / (1 + (snapshotBytes - 1) / chunkCount) != chunkCount)
                throw new ArgumentOutOfRangeException(nameof(chunkCount));
            if (authorityStateBytes < 0) throw new ArgumentOutOfRangeException(nameof(authorityStateBytes));
            if (predictionStateBytes < 0) throw new ArgumentOutOfRangeException(nameof(predictionStateBytes));

            checked
            {
                AuthorityStateBytes = authorityStateBytes;
                PredictionStateBytes = predictionStateBytes;
                int commands = options.CommandsPerFrame;
                snapshotSize = snapshotBytes;
                commandsPerFrame = commands;
                CommandsPerQueue = options.ReceiveWindow * commands;
                LocalInputCapacity = options.PredictionSteps * commands;
                RulingCapacity = Math.Max(64, LocalInputCapacity);

                // PendingFrame 和 BufferedSlot 各含两个 32 位字段及一个含引用的 ConfirmedFrame。
                long slots = (long)options.ReceiveWindow * (IntPtr.Size == 8 ? 24 : 16);
                long pool = 16L * CommandsPerQueue;
                ReceiveQueueBytes = RecoveryQueueBytes = slots + pool;
                // 即使未传预测规则，驱动仍创建本地输入、已裁定历史和单帧预测命令区。
                long inputs = 52L * LocalInputCapacity;
                long rulings = 20L * RulingCapacity;
                PredictionBufferBytes = inputs + rulings + 16L * commands;
                // 单槽快照环（含帧号、占用位）和哈希工作区。
                SnapshotBufferBytes = 2L * snapshotBytes + sizeof(uint) + sizeof(bool);
                ConnectionBufferBytes = 16L * commands + RealtimeInputWire.MaxPacketBytes + PacketHeader.ByteSize + 8
                    + 2 * 32 * sizeof(double) + 2 * 16 * (2 * sizeof(double)); // 抖动和时钟采样
                OpenBytes = AuthorityStateBytes + PredictionStateBytes + ReceiveQueueBytes +
                    PredictionBufferBytes + SnapshotBufferBytes + ConnectionBufferBytes;
                RecoveryTransferBytes = (long)snapshotBytes + chunkCount;
                RecoveringBytes = OpenBytes + RecoveryQueueBytes + RecoveryTransferBytes;
                var budget = options.RecoveryBudget;
                SharedRecoveryCapacity = budget == null ? null :
                    (int)Math.Min(budget.MaxRecoveries, Math.Min(budget.MaxBytes / RecoveryTransferBytes, budget.MaxFrameRingBytes / RecoveryQueueBytes));
                ExceedsInt32ArrayBytes = Math.Max(Math.Max(slots, pool), Math.Max(inputs, rulings)) > int.MaxValue;
            }
        }

        /// <summary>
        /// 同规格会话的数组载荷。索引槽数传目标运行时 Dictionary 实际容量（如 EnsureCapacity(0)），
        /// 不传 Count。每个索引槽含一个 int 桶和包含哈希、链接、键、值的条目。
        /// recovering 计入正在恢复以及仍缓存整套恢复数组的会话，同一会话只计一次。
        /// 元素宽度按 .NET 8 64 位实测，其他运行时需重新核对布局。
        /// </summary>
        public long SessionBytes(int sessions, int pendingInputs = 0, int inputIndexSlots = 0,
            bool verification = false, int events = 0, int eventIndexSlots = 0, int recovering = 0)
        {
            if (sessions < 0) throw new ArgumentOutOfRangeException(nameof(sessions));
            if (recovering < 0 || recovering > sessions) throw new ArgumentOutOfRangeException(nameof(recovering));
            ValidateIndex(pendingInputs, inputIndexSlots, nameof(pendingInputs), nameof(inputIndexSlots));
            ValidateIndex(events, eventIndexSlots, nameof(events), nameof(eventIndexSlots));
            checked
            {
                long pending = 80L * pendingInputs + 20L * inputIndexSlots;
                long presentation = 16L * events + 28L * eventIndexSlots;
                // HoraiSession.EnableVerification 保留三个窗口和一个边界样本。
                long samples = verification ? (64 * 3 + 1) * 40L : 0;
                return sessions * (OpenBytes + pending + presentation + samples)
                    + recovering * (RecoveryQueueBytes + RecoveryTransferBytes);
            }
        }

        private static void ValidateIndex(int capacity, int slots, string capacityName, string slotsName)
        {
            if (capacity < 0) throw new ArgumentOutOfRangeException(capacityName);
            if (slots < capacity || (capacity == 0 && slots != 0)) throw new ArgumentOutOfRangeException(slotsName);
        }

        /// <summary>
        /// 每房一份排序器和满载的补帧环。receiptIndexSlots 为一房所有玩家回执字典的实际容量之和。
        /// CommittedRoom 另传房间和发布者各一份导出镜像及可选头部的实测长度，自动计入一份规则快照。
        /// 不含持久化存储、临时序列化副本、外部规则对象和宿主工作区。
        /// </summary>
        public long RoomBytes(int rooms, int actors, int history, long receiptIndexSlots = 0,
            int roomImageBytes = 0, int publisherImageBytes = 0, int headerBytes = 0)
        {
            if (rooms < 0) throw new ArgumentOutOfRangeException(nameof(rooms));
            if (actors < 1) throw new ArgumentOutOfRangeException(nameof(actors));
            if (history < 1) throw new ArgumentOutOfRangeException(nameof(history));
            if (receiptIndexSlots < 0) throw new ArgumentOutOfRangeException(nameof(receiptIndexSlots));
            if (roomImageBytes < 0) throw new ArgumentOutOfRangeException(nameof(roomImageBytes));
            if (publisherImageBytes < 0 || (roomImageBytes == 0) != (publisherImageBytes == 0))
                throw new ArgumentOutOfRangeException(nameof(publisherImageBytes));
            if (headerBytes < 0 || (headerBytes > 0 && roomImageBytes == 0))
                throw new ArgumentOutOfRangeException(nameof(headerBytes));
            checked
            {
                // 每人两个计数、两个引用和 4096 位去重窗口（额外一个边界字）。
                long perActor = 8 + 2 * IntPtr.Size + (4096 / 64 + 1) * sizeof(ulong);
                long commands = 16L * commandsPerFrame;
                long room = actors * perActor + commands + 48L * receiptIndexSlots;
                long frames = history * ((IntPtr.Size == 8 ? 32 : 20) + commands);
                long committed = roomImageBytes == 0 ? 0 : (long)roomImageBytes + publisherImageBytes + headerBytes + 2L * snapshotSize;
                return rooms * (room + frames + committed);
            }
        }

        /// <summary>
        /// 同规格 HoraiRoom 的满载数组预算。房间、发布者镜像和头部传每房新旧版本中的较大长度，
        /// receiptIndexSlots 同 RoomBytes。generations 表示已绑定过玩家（V2）。
        /// committing 和 recovering 分别为正在封帧和保留原房间同时重开的房间数，两组不重叠。
        /// externalBytesPerRoom 可计入存储适配器常驻的独立镜像。未计外部规则、序列化工作区、
        /// 对象头和未回收垃圾。按 .NET 8 64 位布局估算，结果不是进程内存上限。
        /// </summary>
        public HoraiRoomPeak RoomPeak(int rooms, int actors, int history, int roomImageBytes,
            int publisherImageBytes, int headerBytes, long receiptIndexSlots = 0, bool generations = true,
            int committing = 0, int recovering = 0, long externalBytesPerRoom = 0)
        {
            if (rooms < 0) throw new ArgumentOutOfRangeException(nameof(rooms));
            if (committing < 0 || committing > rooms) throw new ArgumentOutOfRangeException(nameof(committing));
            if (recovering < 0 || recovering > rooms - committing) throw new ArgumentOutOfRangeException(nameof(recovering));
            if (roomImageBytes <= 0) throw new ArgumentOutOfRangeException(nameof(roomImageBytes));
            if (headerBytes <= 0) throw new ArgumentOutOfRangeException(nameof(headerBytes));
            if (externalBytesPerRoom < 0) throw new ArgumentOutOfRangeException(nameof(externalBytesPerRoom));
            checked
            {
                long core = RoomBytes(1, actors, history, receiptIndexSlots, roomImageBytes, publisherImageBytes, headerBytes);
                long generationBytes = generations ? (long)actors * sizeof(ushort) : 0;
                // V1 版本、修订号、三段长度和 SHA-256 共 56 字节。V2 追加人数和代次。
                long image = 56L + headerBytes + roomImageBytes + publisherImageBytes + snapshotSize
                    + (generations ? sizeof(int) + generationBytes : 0);
                long wrapper = (long)actors * IntPtr.Size + 16L * history + generationBytes;
                // RestoreCheckpoint 填充可变命令区，封帧覆盖旧槽时还保留该槽的不可变命令副本。
                long extraFrame = 16L * commandsPerFrame;
                long resident = rooms * (core + wrapper + extraFrame + externalBytesPerRoom);
                // 候选房间共享头部、输入引用表、采样环及代次。重开则读入整份镜像并独立还原所有数组。
                // 已将两个规则数组计入常驻。提交只新增镜像，重开初始尚未分配备用数组。
                long commit = committing * (core - 2L * snapshotSize - headerBytes + extraFrame + image);
                long recovery = recovering * (core - snapshotSize + wrapper + image);
                return new HoraiRoomPeak(image, resident, commit, recovery);
            }
        }

        /// <summary>
        /// 跨会话和房间独立计数的快照载荷。共享发送按副本计。后台哈希每份额外快照计一次，
        /// 恢复校验仅读取当前下载时无需重复计入，尚未退出的旧读者持有的独立快照需计入。
        /// 不含任务对象、线程栈和调度开销。
        /// </summary>
        public long ExtraSnapshotBytes(int senderCopies, int backgroundCopies)
        {
            if (senderCopies < 0) throw new ArgumentOutOfRangeException(nameof(senderCopies));
            if (backgroundCopies < 0) throw new ArgumentOutOfRangeException(nameof(backgroundCopies));
            return checked(((long)senderCopies + backgroundCopies) * snapshotSize);
        }
    }

    /// <summary>除 CheckpointBytes 为单份镜像长度外，均为指定房间数的合计字节。</summary>
    public readonly struct HoraiRoomPeak
    {
        public long CheckpointBytes { get; }
        public long ResidentBytes { get; }
        public long CommitExtraBytes { get; }
        public long RecoveryExtraBytes { get; }
        public long ConcurrentPeakBytes { get; }

        internal HoraiRoomPeak(long checkpoint, long resident, long commit, long recovery)
        {
            CheckpointBytes = checkpoint;
            ResidentBytes = resident;
            CommitExtraBytes = commit;
            RecoveryExtraBytes = recovery;
            // 按提交和恢复同时发生估算容量，实际进程占用还会受到对象开销和分配器的影响。
            ConcurrentPeakBytes = checked(resident + commit + recovery);
        }
    }
}
