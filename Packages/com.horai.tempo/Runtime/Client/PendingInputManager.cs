#nullable enable
using System;
using System.Collections.Generic;

namespace Horai
{
    /// <summary>自定义传输提供可靠发送，返回值只表示本地发送结果。回执由宿主交给 ApplyFeedback。</summary>
    public interface IPendingInputTransport
    {
        bool IsOnline { get; }
        bool Submit(RealtimeInputRequest input);
        bool Query(uint sequence);
    }

    public interface IVerifiedInputTransport : IPendingInputTransport
    {
        bool SupportsVerifiedQueries { get; }
        bool Query(RealtimeInputRequest input);
    }

    /// <summary>
    /// 单个房间内单个玩家的可选输入管理器。宿主在同一线程以单调秒驱动 Update，离线期间也要调用。
    /// 业务按递增序号提交。超时只表示仍需核实，Completed 的 NeedsQuery 不能当成服务端拒绝。
    /// </summary>
    public sealed partial class PendingInputManager : IDisposable
    {
        // 只索引仍未收尾的序号，预分配并在回调前移除。超时遍历仍保持原槽位顺序。
        private readonly Dictionary<uint,int> slots;
        private struct Entry
        {
            public RealtimeInputRequest Original;
            public double Deadline, Next;
            public InputRuling? Known;
            public int Retries;
            public bool RetryOriginal, QueryOnly, Predicted, Waiting;
            public uint RetryFromStep;
        }

        private readonly IPendingInputTransport transport;
        private readonly int actor, maxRetries;
        private readonly double retrySeconds, timeoutSeconds;
        private readonly Entry[] entries;
        // 下次从此处查找最低空槽。释放时在回调前回退，保持重入提交和遍历顺序。
        private int firstCandidate;
        private uint allocated, submitted;
        private double now;
        private bool disposed;
        internal Action? Detach;
        internal Action<HoraiTraceKind,uint,InputDisposition>? TraceEvent;
        internal Action? SaveJournal;
        internal Exception? JournalError { get; private set; }
        private bool saving;

        private bool Checkpoint()
        {
            if (SaveJournal == null) return true;
            if (JournalError != null) return false;
            saving = true;
            try { SaveJournal(); return !disposed; }
            catch (Exception error)
            {
                // 存储异常可能发生在持久化之后。冻结分配和重试，不回退序号。
                JournalError = error;
                TraceEvent?.Invoke(HoraiTraceKind.StorageFailed,0,InputDisposition.Unknown);
                return false;
            }
            finally { saving = false; }
        }
        public int PendingCount { get; private set; }
        internal readonly SafeSignal<RealtimeInputRequest, InputRuling> completed = new SafeSignal<RealtimeInputRequest, InputRuling>();
        public event Action<RealtimeInputRequest, InputRuling>? Completed
        {
            add => completed.Add(value);
            remove => completed.Remove(value);
        }

        public PendingInputManager(IPendingInputTransport transport, int actor, int capacity = 64,
            double retrySeconds = .25, double timeoutSeconds = 10, int maxRetries = 16)
        {
            this.transport = transport ?? throw new ArgumentNullException(nameof(transport));
            if (actor < 0) throw new ArgumentOutOfRangeException(nameof(actor));
            if (capacity < 1) throw new ArgumentOutOfRangeException(nameof(capacity));
            if (maxRetries < 0) throw new ArgumentOutOfRangeException(nameof(maxRetries));
            if (!(retrySeconds > 0) || double.IsInfinity(retrySeconds)) throw new ArgumentOutOfRangeException(nameof(retrySeconds));
            if (!(timeoutSeconds > 0) || double.IsInfinity(timeoutSeconds)) throw new ArgumentOutOfRangeException(nameof(timeoutSeconds));
            this.actor = actor;
            this.retrySeconds = retrySeconds;
            this.timeoutSeconds = timeoutSeconds;
            this.maxRetries = maxRetries;
            entries = new Entry[capacity];
            slots = new Dictionary<uint,int>(capacity);
        }

        internal bool IsDisposed => disposed;

        internal uint SequenceWatermark => allocated;

        internal void RestoreWatermark(uint high)
        {
            allocated = Math.Max(allocated, high);
            submitted = Math.Max(submitted, high);
        }

        // 覆盖范围只说明序号已体现。恢复日志中的请求必须先由服务器确认载荷身份。
        internal void ConfirmCoverage(uint step, int owner, uint through, ReadOnlySpan<InputCoverageRange> ranges)
        {
            if (owner != actor || disposed || step == 0) return;
            if (PendingCount == 0) return;
            uint limit = submitted;
            // 协议允许乱序和重叠。只对已验证有序且互不相交的大集合做二分。
            bool sorted = ranges.Length >= 32 && PendingCount >= 8;
            for (int i = 1; sorted && i < ranges.Length; i++)
                sorted = ranges[i - 1].Last < ranges[i].First;
            for (int i = 0; i < entries.Length && !disposed; ++i)
            {
                ref var entry = ref entries[i];
                uint seq = entry.Original.Sequence;
                if (seq == 0 || seq > limit || entry.Original.SubmitStep > step ||
                    entry.Known?.ExecutionStep > step || seq <= restoredThrough) continue;
                if (seq <= through || ContainsSequence(ranges, seq, sorted))
                    Finish(i, new InputRuling(actor, seq, InputDisposition.Covered, step));
            }
        }

        private static bool ContainsSequence(ReadOnlySpan<InputCoverageRange> ranges, uint seq, bool sorted)
        {
            if (!sorted)
            {
                foreach (var range in ranges)
                    if (seq >= range.First && seq <= range.Last) return true;
                return false;
            }
            int low = 0, high = ranges.Length - 1;
            while (low <= high)
            {
                int mid = low + ((high - low) >> 1);
                var range = ranges[mid];
                if (seq < range.First) high = mid - 1;
                else if (seq > range.Last) low = mid + 1;
                else return true;
            }
            return false;
        }

        private uint restoredThrough;
        internal bool TryOriginal(uint sequence, out RealtimeInputRequest input)
        {
            if (slots.TryGetValue(sequence, out int i)) { input = entries[i].Original; return true; }
            input = default;
            return false;
        }

        internal void ConfirmCommand(OrderedCommand command, uint step)
        {
            if (disposed || command.Actor != actor || command.Sequence == 0 || step == 0) return;
            if (slots.TryGetValue(command.Sequence, out int i))
            {
                var original = entries[i].Original;
                bool matches = original.Action == command.Action && original.Argument == command.Argument;
                if (command.Sequence <= restoredThrough) return;
                Finish(i, matches
                    ? new InputRuling(actor, command.Sequence, InputDisposition.Applied, step)
                    : new InputRuling(actor, command.Sequence, InputDisposition.SequenceConflict));
                return;
            }
        }

        /// <summary>预览下一可用序号。提交是否已接管以 TrySubmit 返回值为准，重试沿用原序号。</summary>
        public bool TryNextSequence(out uint sequence)
        {
            sequence = 0;
            if (disposed || allocated == uint.MaxValue) return false;
            started = true;
            sequence = ++allocated;
            return true;
        }

        private void Advance(double seconds)
        {
            if (!(seconds >= now) || double.IsInfinity(seconds)) throw new ArgumentOutOfRangeException(nameof(seconds));
            now = seconds;
        }

        /// <summary>成功表示已接管原请求。即使发送失败也保留序号，避免重复执行。</summary>
        public bool TrySubmit(RealtimeInputRequest input, double seconds) =>
            TrySubmit(input, seconds, out _);

        internal bool TrySubmit(RealtimeInputRequest input, double seconds, out bool sent)
        {
            sent = false;
            Advance(seconds);
            if (Full || disposed || saving || JournalError != null || !transport.IsOnline || input.Sequence <= submitted ||
                input.SubmitStep == 0 || input.ExpireStep < input.SubmitStep) return false;
            for (int i = firstCandidate; i < entries.Length; i++)
            {
                if (entries[i].Original.Sequence != 0) continue;
                entries[i] = new Entry { Original = input, Deadline = now + timeoutSeconds, Next = now + retrySeconds };
                firstCandidate = i + 1;
                started = true;
                submitted = input.Sequence;
                allocated = Math.Max(allocated, submitted);
                slots.Add(input.Sequence, i);
                PendingCount++;
                TraceEvent?.Invoke(HoraiTraceKind.Created,input.Sequence,InputDisposition.Unknown);
                if (!Checkpoint())
                {
                    if (!disposed)
                    {
                        entries[i] = default;
                        firstCandidate = i;
                        slots.Remove(input.Sequence);
                        PendingCount--;
                    }
                    return false;
                }
                if (Writer != null) { DeferSend(i,true,true); return true; }
                if (SaveJournal != null) TraceEvent?.Invoke(HoraiTraceKind.Persisted,input.Sequence,InputDisposition.Unknown);
                sent = transport.Submit(input);
                TraceEvent?.Invoke(sent ? HoraiTraceKind.Sent : HoraiTraceKind.SendFailed,input.Sequence,InputDisposition.Unknown);
                return true;
            }
            return false;
        }

        // 发送回调可以同步收尾、复用槽位或改变重试策略。按序号重新查找，已有裁定时不再猜测。
        private InputStatus[]? recent;
        private int cursor;
        internal void TrackResults() => recent = new InputStatus[entries.Length];
        internal bool Full => heldAcks + PendingCount + (results?.Count ?? 0) >= entries.Length;
        internal void MarkPredicted(uint sequence)
        {
            if (slots.TryGetValue(sequence, out int i)) entries[i].Predicted = true;
        }

        internal bool Status(uint sequence, out InputStatus status)
        {
            status = default;
            if (disposed || sequence == 0) return false;
            if (slots.TryGetValue(sequence, out int i))
            {
                ref var e = ref entries[i];
                status = new InputStatus(e.Original, e.Known, e.Retries, e.Predicted, e.QueryOnly, false, sequence <= restoredThrough);
                return true;
            }
            if (recent != null)
                foreach (var s in recent)
                    if (s.Sequence == sequence) { status = s; return true; }
            if (results != null)
                for (int j=0;j<(Writer == null ? results.Count : VisibleResults);j++)
                {
                    var pair=results[j];
                    if (pair.Input.Sequence == sequence)
                    {
                        status = new InputStatus(pair.Input, pair.Ruling, 0, false, true, true, true, false);
                        return true;
                    }
                }
            return false;
        }

        internal bool CanPredict(uint sequence) =>
            JournalError == null && slots.TryGetValue(sequence, out int index) &&
            !entries[index].Known.HasValue && !entries[index].QueryOnly;

        internal bool RecoveryEvidence { get; set; }
        internal bool RequiresEvidence(uint sequence) => RecoveryEvidence && sequence <= restoredThrough && slots.ContainsKey(sequence);

        public void ApplyFeedback(InputRuling ruling)
        {
            if (ruling.Sequence > restoredThrough) ApplyRuling(ruling);
        }

        /// <summary>仅供传输层交付已鉴权且回显完整原请求的查询结果。仅凭序号或快照覆盖不能验证恢复日志。</summary>
        public bool ApplyVerifiedFeedback(RealtimeInputRequest original, InputRuling ruling)
        {
            if (disposed || ruling.Actor != actor || ruling.Sequence != original.Sequence ||
                !RealtimeInputWire.IsValid(ruling) || ruling.Disposition == InputDisposition.Covered ||
                !TryOriginal(ruling.Sequence, out var expected) ||
                original.SubmitStep != expected.SubmitStep || original.ExpireStep != expected.ExpireStep ||
                original.Action != expected.Action || original.Argument != expected.Argument) return false;
            ApplyRuling(ruling);
            return true;
        }

        private void ApplyRuling(InputRuling ruling)
        {
            if (disposed || ruling.Actor != actor || ruling.Sequence == 0 ||
                (ruling.Disposition == InputDisposition.NeedsQuery ? ruling.ExecutionStep != 0 : !RealtimeInputWire.IsValid(ruling))) return;
            if (slots.TryGetValue(ruling.Sequence, out int i))
            {
                ref Entry entry = ref entries[i];
                switch (ruling.Disposition)
                {
                    case InputDisposition.Capacity:
                    case InputDisposition.FrameCapacity:
                    case InputDisposition.ActorRateLimited:
                    case InputDisposition.AheadOfWindow:
                        if (!entry.QueryOnly)
                        {
                            entry.Known = ruling;
                            entry.RetryOriginal = true;
                            entry.RetryFromStep = Math.Max(entry.RetryFromStep, ruling.RetryFromStep);
                        }
                        break;
                    case InputDisposition.SequenceConflict:
                    case InputDisposition.Applied:
                    case InputDisposition.Covered:
                    case InputDisposition.Expired:
                    case InputDisposition.Rejected:
                    case InputDisposition.MatchCapacityExhausted:
                        Finish(i, ruling);
                        break;
                    default:
                        // 已排队或结论不明时，迟到的限流回执不能重新开启提交。
                        if (entry.Known?.Disposition != InputDisposition.Queued)
                            entry.Known = ruling;
                        entry.QueryOnly = true;
                        if (ruling.Disposition==InputDisposition.Queued)
                            TraceEvent?.Invoke(HoraiTraceKind.Accepted,ruling.Sequence,ruling.Disposition);
                        break;
                }
                return;
            }
        }

        // 先完成本地跟踪与日志处理，再通知业务。若结果仍需查询，业务必须保留原请求身份继续核对。
        private void Finish(int index, InputRuling ruling)
        {
            ref Entry entry = ref entries[index];
            if (JournalError != null) return;
            var saved = entry;
            firstCandidate = Math.Min(firstCandidate, index);
            var original = entry.Original;
            entry = default;
            slots.Remove(original.Sequence);
            PendingCount--;
            results?.Add((original, ruling));
            // 水位即使在最后一个请求收尾后也保留。失败时原日志仍可用于只读查询。
            if (!Checkpoint())
            {
                // 落盘结果不明，不发布完成事件。保留内存证据，调用方须重读可信日志。
                if (!disposed)
                {
                    if (results != null) results.RemoveAt(results.Count - 1);
                    entry = saved;
                    slots.Add(original.Sequence, index);
                    PendingCount++;
                }
                return;
            }
            if (Writer == null) PublishResult(original,ruling,saved);
            else DeferResult(original,ruling,saved);
        }

        private void DeferResult(RealtimeInputRequest original, InputRuling ruling, Entry saved)
        {
            Defer(() => { VisibleResults++; PublishResult(original,ruling,saved); });
        }

        // 同步模式可立即发布，后台模式需等对应版本写入成功。回调表示跟踪结束，不保证奖励入账。
        private void PublishResult(RealtimeInputRequest original, InputRuling ruling, Entry saved)
        {
            if (recent != null)
            {
                recent[cursor] = new InputStatus(original, ruling, saved.Retries, saved.Predicted, saved.QueryOnly, true, original.Sequence <= restoredThrough);
                cursor = (cursor + 1) % recent.Length;
            }
            TraceEvent?.Invoke(HoraiTraceKind.Completed,original.Sequence,ruling.Disposition);
            completed.Invoke(original, ruling);
        }

        /// <summary>可传入当前权威帧来遵守服务端的最早重试帧，省略时只按时间限速。</summary>
        public void Update(double seconds, uint? currentStep = null)
        {
            Advance(seconds);
            if (saving || JournalError != null) return;
            latestStep=currentStep;
            PublishDurable();
            for (int i = 0; i < entries.Length && PendingCount > 0 && JournalError == null; i++)
            {
                ref Entry entry = ref entries[i];
                uint sequence = entry.Original.Sequence;
                if (sequence == 0) continue;
                if (now >= entry.Deadline)
                {
                    Finish(i, new InputRuling(actor, sequence, InputDisposition.NeedsQuery));
                    continue;
                }
                if (!transport.IsOnline) { entry.QueryOnly = true; continue; }
                if (entry.Waiting || now < entry.Next || entry.Retries >= maxRetries) continue;
                bool retry = entry.RetryOriginal && !entry.QueryOnly && !(currentStep >= entry.Original.ExpireStep);
                if (retry && (ulong?)currentStep + 1 < entry.RetryFromStep) continue;
                entry.Next = now + retrySeconds;
                entry.Retries++;
                // 每次明确的临时拒绝只允许重发一次。重发后若回执丢失，下一轮先查询。
                entry.RetryOriginal = false;
                // 先消耗并落盘重试额度，即使此处进程退出也不能反复重获额度。
                if (!Checkpoint()) return;
                if (Writer != null) { DeferSend(i,false,retry); continue; }
                TraceEvent?.Invoke(HoraiTraceKind.Retry,sequence,InputDisposition.Unknown);
                if (retry) transport.Submit(entry.Original);
                else if (transport is IVerifiedInputTransport verified && verified.SupportsVerifiedQueries)
                    verified.Query(entry.Original);
                else transport.Query(sequence);
            }
        }

        public void Dispose()
        {
            if (disposed) return;
            disposed = true;
            Detach?.Invoke();
            Detach = null;
            deferred.Clear();
            SaveJournal = null;
            TraceEvent = null;
            completed.Clear();
            completed.Error = null;
            results?.Clear();
            slots.Clear();
            PendingCount = 0;
            Array.Clear(entries, 0, entries.Length);
        }
    }

    public static class PendingInputSessionExtensions
    {
        private sealed class Adapter<TRule> : IVerifiedInputTransport where TRule : class, IFixedStepRule
        {
            private readonly HoraiSession<TRule> session;
            internal Adapter(HoraiSession<TRule> session) => this.session = session;
            public bool IsOnline => session.Phase == SessionPhase.Online;
            public bool Submit(RealtimeInputRequest input) => session.SubmitManaged(input);
            public bool SupportsVerifiedQueries => session.SupportsVerifiedQueries;
            public bool Query(RealtimeInputRequest input) => session.QueryOriginal(input);
            public bool Query(uint sequence) => session.Query(sequence);
        }

        /// <summary>只接入回执，业务仍需每帧调用管理器 Update，并在离开房间时 Dispose。</summary>
        public static PendingInputManager AttachPendingInputs<TRule>(this HoraiSession<TRule> session,
            int actor, int capacity = 64, double retrySeconds = .25, double timeoutSeconds = 10, int maxRetries = 16)
            where TRule : class, IFixedStepRule
        {
            if (session == null) throw new ArgumentNullException(nameof(session));
            var manager = new PendingInputManager(new Adapter<TRule>(session), actor, capacity,
                retrySeconds, timeoutSeconds, maxRetries);
            manager.RecoveryEvidence = session.SupportsVerifiedQueries &&
                ((session.RequiredContract?.Features ?? 0) & SessionContract.RecoveryEvidence) != 0;
            session.BindInputs(actor, manager);
            manager.completed.Error = session.RecordObserverError;
            manager.completed.CanContinue = () => !manager.IsDisposed && session.Phase != SessionPhase.Closed;
            session.Driver.InputFeedback += manager.ApplyFeedback;
            session.Driver.RepeatedTemporaryFeedback += manager.ApplyFeedback;
            manager.Detach = () =>
            {
                session.UnbindInputs(manager);
                session.Driver.InputFeedback -= manager.ApplyFeedback;
                session.Driver.RepeatedTemporaryFeedback -= manager.ApplyFeedback;
            };
            return manager;
        }
    }
}
