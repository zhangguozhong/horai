using System;
using System.Collections.Generic;

namespace Horai.Server
{
    // 由调度器串行访问，工厂与释放条件不得重入管理器。房间的所有权归管理器。
    public sealed class RoomManager<TKey, T> : IDisposable where TKey : notnull where T : IDisposable
    {
        private readonly Dictionary<TKey, T> rooms = new Dictionary<TKey, T>();
        private bool disposed;

        public int Capacity { get; }
        public int Count => rooms.Count;

        public RoomManager(int capacity)
        {
            if (capacity <= 0) throw new ArgumentOutOfRangeException(nameof(capacity));
            Capacity = capacity;
        }

        /// <summary>相同对局复用已创建的房间。达到容量上限时仍可取回已有房间，新对局需要由宿主另行调度。</summary>
        public T GetOrCreate(TKey key, Func<T> create)
        {
            if (disposed) throw new ObjectDisposedException(nameof(RoomManager<TKey, T>));
            if (rooms.TryGetValue(key, out var room)) return room;
            if (rooms.Count >= Capacity) throw new InvalidOperationException("Room capacity reached.");
            if (create == null) throw new ArgumentNullException(nameof(create));
            room = create();
            if (room is null) throw new InvalidOperationException("Room factory returned null.");
            rooms.Add(key, room);
            return room;
        }

        public bool TryGet(TKey key, out T room) => rooms.TryGetValue(key, out room!);

        // 调用方检查保留期、结算和邮箱状态。先解绑再释放，避免暴露正在销毁的房间。
        public bool TryRemove(TKey key, Predicate<T> canRelease)
        {
            if (canRelease == null) throw new ArgumentNullException(nameof(canRelease));
            if (!rooms.TryGetValue(key, out var room) || !canRelease(room)) return false;
            rooms.Remove(key);
            room.Dispose();
            return true;
        }

        public void Dispose()
        {
            if (disposed) return;
            disposed = true;
            var remaining = new List<T>(rooms.Values);
            rooms.Clear();
            var failures = new List<Exception>();
            foreach (var room in remaining)
            {
                try { room.Dispose(); }
                catch (Exception error) { failures.Add(error); }
            }
            if (failures.Count > 0) throw new AggregateException(failures);
        }
    }
}
