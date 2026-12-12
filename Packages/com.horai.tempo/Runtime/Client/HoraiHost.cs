#nullable enable
using System;
using System.Collections.Generic;

namespace Horai
{
    public readonly struct EventKey : IEquatable<EventKey>
    {
        public readonly uint Step, Entity;
        public readonly ushort Kind, Ordinal;

        /// <summary>同一逻辑帧内，用实体、事件类型和稳定顺序区分多次效果。预测与确认必须生成同一个键。</summary>
        public EventKey(uint step, uint entity, ushort kind, ushort ordinal)
        {
            Step = step;
            Entity = entity;
            Kind = kind;
            Ordinal = ordinal;
        }

        public bool Equals(EventKey other) => Step == other.Step && Entity == other.Entity &&
            Kind == other.Kind && Ordinal == other.Ordinal;
        public override bool Equals(object? other) => other is EventKey key && Equals(key);
        public override int GetHashCode() => HashCode.Combine(Step, Entity, Kind, Ordinal);
    }

    public sealed class HoraiHost<TView> where TView : struct
    {
        private readonly Func<TView, TView, float, TView> interpolate;
        private readonly SafeSignal<TView> present = new SafeSignal<TView>();
        private readonly SafeSignal<EventKey> play = new SafeSignal<EventKey>(), revoke = new SafeSignal<EventKey>();
        public long CallbackErrors { get; private set; }
        public Exception? LastCallbackError { get; private set; }
        private void OnError(Exception error) { CallbackErrors++; LastCallbackError = error; }
        private readonly TrackedEvent[] events;
        // 索引只负责去重。重演和退役仍按槽号撤销，避免哈希顺序影响表现回调。
        private readonly Dictionary<EventKey, int> eventSlots;
        // 只遍历最高占用槽以内的范围，保留撤销顺序及回调期间的再入行为。
        private int freeSearchStart, scanEnd;
        private TView previous, current;
        private bool hasView;
        private uint retiredThrough;

        public int ActiveEventCount => eventSlots.Count;
        public int PeakEventCount { get; private set; }
        // Counts submissions refused at capacity. A later submission may succeed after retirement.
        public long EventWindowFullCount { get; private set; }

        public HoraiHost(Func<TView, TView, float, TView> interpolate, Action<TView> present,
            Action<EventKey> play, Action<EventKey> revoke, int eventCapacity = 256)
        {
            if (eventCapacity < 1)
                throw new ArgumentOutOfRangeException(nameof(eventCapacity));
            this.interpolate = interpolate ?? throw new ArgumentNullException(nameof(interpolate));
            this.present.Add(present ?? throw new ArgumentNullException(nameof(present)));
            this.present.Error = OnError;
            this.play.Add(play ?? throw new ArgumentNullException(nameof(play)));
            this.play.Error = OnError;
            this.revoke.Add(revoke ?? throw new ArgumentNullException(nameof(revoke)));
            this.revoke.Error = OnError;
            events = new TrackedEvent[eventCapacity];
            eventSlots = new Dictionary<EventKey, int>(eventCapacity);
        }

        /// <summary>提交新的显示状态。瞬移或切换快照时传入 snap，同步重置插值起点，避免穿过中间位置。</summary>
        public void SetView(in TView view, bool snap = false)
        {
            previous = snap || !hasView ? view : current;
            current = view;
            hasView = true;
        }

        public void Present(double alpha)
        {
            if (hasView)
            {
                try { present.Invoke(interpolate(previous, current, (float)Math.Max(0, Math.Min(1, alpha)))); }
                catch (Exception error) { OnError(error); }
            }
        }

        public void Predict(EventKey key) => Record(key, confirmed: false);
        public void Confirm(EventKey key) => Record(key, confirmed: true);

        // 回滚可能使先前预测出的表现事件消失。先标记受影响的事件，让重演中再次出现的同一事件保留原表现。
        /// <summary>从首个可能变化的步开始标记未确认事件。重演时再次出现的事件沿用原键。</summary>
        public void BeginReplay(uint firstInvalidStep)
        {
            for (int i = 0; i < scanEnd; i++)
            {
                ref var item = ref events[i];
                if (item.Key.Step != 0 && item.Key.Step >= firstInvalidStep && !item.Confirmed)
                    item.ReplayMissing = true;
            }
        }

        // 重演结束后撤销仍缺失的事件。比如一次预测扣杀被权威输入否决，就要撤掉它对应的表现。
        /// <summary>撤销重演后仍未出现的预测效果。已经确认的事件不会因本轮重演消失。</summary>
        public void EndReplay()
        {
            for (int i = 0; i < scanEnd; i++)
            {
                ref var item = ref events[i];
                if (!item.ReplayMissing)
                    continue;
                EventKey key = item.Key;
                ReleaseSlot(i);
                revoke.Invoke(key);
            }
        }

        /// <summary>确认不会再补播这些帧后释放事件槽位。过早退役会使迟到的有效效果也被忽略。</summary>
        public void RetireThrough(uint step)
        {
            retiredThrough = Math.Max(retiredThrough, step);
            for (int i = 0; i < scanEnd; i++)
            {
                ref var item = ref events[i];
                if (item.Key.Step == 0 || item.Key.Step > retiredThrough)
                    continue;
                var previous = item;
                ReleaseSlot(i);
                if (!previous.Confirmed)
                    revoke.Invoke(previous.Key);
            }
        }

        private void ReleaseSlot(int slot)
        {
            // 在撤销回调前释放键和槽位，允许回调同步提交新事件。
            eventSlots.Remove(events[slot].Key);
            events[slot] = default;
            while (scanEnd > 0 && events[scanEnd - 1].Key.Step == 0) scanEnd--;
            freeSearchStart = Math.Min(freeSearchStart, slot);
        }

        private void Record(EventKey key, bool confirmed)
        {
            if (key.Step <= retiredThrough)
                return;

            if (eventSlots.TryGetValue(key, out int slot))
            {
                ref var item = ref events[slot];
                item.Confirmed |= confirmed;
                item.ReplayMissing = false;
                return;
            }
            if (ActiveEventCount == events.Length)
            {
                // 窗口满时舍弃这一次新表现并累计计数。已有事件仍可去重，战斗帧和结算继续正常推进。
                EventWindowFullCount++;
                return;
            }

            // 只有插入新键才查找空槽，从最早可能为空的位置继续，保持原来的最低槽号优先。
            while (events[freeSearchStart].Key.Step != 0)
                freeSearchStart++;
            int free = freeSearchStart++;
            eventSlots.Add(key, free);
            scanEnd = Math.Max(scanEnd, free + 1);
            events[free] = new TrackedEvent { Key = key, Confirmed = confirmed };
            PeakEventCount = Math.Max(PeakEventCount, ActiveEventCount);
            play.Invoke(key);
        }

        private struct TrackedEvent
        {
            public EventKey Key;
            public bool Confirmed, ReplayMissing;
        }
    }
}
