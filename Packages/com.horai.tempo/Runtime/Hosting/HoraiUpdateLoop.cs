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

        /// <summary>每个渲染帧先收包再推进。回调已调用 HoraiClient.Update 时，不要从另一个组件再次驱动同一会话。</summary>
        public void Bind(Action pollTransport, Action<double, double> advanceAndPresent)
        {
            pump = pollTransport ?? throw new ArgumentNullException(nameof(pollTransport));
            renderFrame = advanceAndPresent ?? throw new ArgumentNullException(nameof(advanceAndPresent));
        }

        /// <summary>离局时解除两个回调。会话和网络连接仍由创建它们的宿主释放。</summary>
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
