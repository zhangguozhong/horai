#nullable enable
using System;

namespace Horai
{
    // 单线程通知。仅在订阅变化时展开委托，逐帧分发不创建数组或闭包。
    // 调用期间增删监听器只影响下一次通知。控制请求可按成功调用数判断是否需要中止。
    internal abstract class SignalBase<THandler> where THandler : Delegate
    {
        private Delegate? combined;
        protected Delegate[] listeners = Array.Empty<Delegate>();
        public Action<Exception>? Error { get; set; }
        public Func<bool>? CanContinue { get; set; }
        public int Count => listeners.Length;
        public void Add(THandler? handler) => Replace(Delegate.Combine(combined, handler));
        public void Remove(THandler? handler) => Replace(Delegate.Remove(combined, handler));
        public void Clear() => Replace(null);
        private void Replace(Delegate? value)
        {
            combined = value;
            listeners = value?.GetInvocationList() ?? Array.Empty<Delegate>();
        }
    }

    internal sealed class SafeSignal : SignalBase<Action>
    {
        public void Invoke()
        {
            foreach (Action handler in listeners)
            {
                if (CanContinue?.Invoke() == false) break;
                try { handler(); }
                catch (Exception e) { Error?.Invoke(e); }
            }
        }
    }

    internal sealed class SafeSignal<T> : SignalBase<Action<T>>
    {
        public void Invoke(T value) => Dispatch(value);

        // 返回正常执行完毕的回调数量，监听器抛出异常或中途停止派发都会影响这个值。
        public int Dispatch(T value)
        {
            int success = 0;
            foreach (Action<T> handler in listeners)
            {
                if (CanContinue?.Invoke() == false) break;
                try { handler(value); success++; }
                catch (Exception e) { Error?.Invoke(e); }
            }
            return success;
        }
    }

    internal sealed class SafeSignal<T, U> : SignalBase<Action<T, U>>
    {
        public void Invoke(T first, U second)
        {
            foreach (Action<T, U> handler in listeners)
            {
                if (CanContinue?.Invoke() == false) break;
                try { handler(first, second); }
                catch (Exception e) { Error?.Invoke(e); }
            }
        }
    }
}
