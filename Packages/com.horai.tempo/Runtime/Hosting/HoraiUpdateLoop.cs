#if UNITY_5_3_OR_NEWER
using System;
using UnityEngine;

namespace Horai
{
    // Bind once at room entry. Poll and consume messages on the same thread as advancing simulation.
    public sealed class HoraiUpdateLoop : MonoBehaviour
    {
        private Action pump;
        private Action<double, double> renderFrame;

        public void Bind(Action pollTransport, Action<double, double> advanceAndPresent)
        {
            pump = pollTransport ?? throw new ArgumentNullException(nameof(pollTransport));
            renderFrame = advanceAndPresent ?? throw new ArgumentNullException(nameof(advanceAndPresent));
        }

        public void Unbind()
        {
            pump = null;
            renderFrame = null;
        }

        // Unity 的一帧可能对应零个或多个逻辑步。先轮询传输，再让驱动根据经过的时间和已收齐的命令决定推进多少步。
        private void Update()
        {
            pump?.Invoke();
            renderFrame?.Invoke(Time.realtimeSinceStartupAsDouble, Time.unscaledDeltaTime);
        }

        private void OnDestroy() => Unbind();
    }
}
#endif
