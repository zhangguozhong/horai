using System;
using kcp2k;

namespace Horai.NativeTransport
{
    internal sealed class ProtectedKcpClient : KcpClient
    {
        private readonly ProtectedKcpDatagrams protection;
        private readonly byte[] sendBuffer = new byte[ProtectedKcpDatagrams.DatagramLimit];
        private readonly byte[] receiveBuffer = new byte[ProtectedKcpDatagrams.PayloadLimit];

        // 客户端与服务端使用大厅授予的同一连接凭据，在 KCP 数据报外层进行保护。逻辑帧本身的封帧顺序不受此层影响。
        public ProtectedKcpClient(Action connected, Action<ArraySegment<byte>, KcpChannel> received,
            Action disconnected, Action<ErrorCode, string> error, ProtectedKcpDatagrams protection)
            : base(connected, received, disconnected, error,
                KcpDualChannelTransport.CreateConfig(protectDatagrams: true), ProtectedKcpDatagrams.DatagramLimit + 1)
        {
            this.protection = protection;
        }

        // 在 KCP 输出数据报时统一封装，握手和确认包也经过这里。
        protected override void RawSend(ArraySegment<byte> data)
        {
            if (protection.TryProtect(data.AsSpan(), sendBuffer, out int written))
                base.RawSend(new ArraySegment<byte>(sendBuffer, 0, written));
        }

        // 无效数据报会被跳过。限制单次尝试次数，给同一线程上的其他会话留出处理时间。
        protected override bool RawReceive(out ArraySegment<byte> segment)
        {
            for (int attempt = 0; attempt < 32 && base.RawReceive(out var wire); attempt++)
            {
                if (!protection.TryOpen(wire.AsSpan(), receiveBuffer, out int written))
                    continue;
                segment = new ArraySegment<byte>(receiveBuffer, 0, written);
                return true;
            }

            segment = default;
            return false;
        }
    }
}
