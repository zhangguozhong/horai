#nullable enable
using Horai;
using System;
using kcp2k;

namespace Horai.NativeTransport
{
    // Tick on the owning thread. Receive callbacks must consume or copy their borrowed segment.
    public sealed class KcpDualChannelTransport : IDisposable
    {
        private readonly KcpClient client;
        private readonly ProtectedKcpDatagrams? protection;
        private bool opened;
        private bool disposed;
        private readonly Action<ArraySegment<byte>, bool> receive;

        public bool Connected => client.connected;

        public KcpDualChannelTransport(Action connected, Action<ArraySegment<byte>, bool> receive,
            Action disconnected, Action<string> error)
            : this(connected, receive, disconnected, error, null) { }

        // The caller leases the key once from the HTTPS lobby and hands ownership to this transport.
        public KcpDualChannelTransport(Action connected, Action<ArraySegment<byte>, bool> receive,
            Action disconnected, Action<string> error, ProtectedKcpDatagrams? protection)
        {
            this.receive = receive ?? throw new ArgumentNullException(nameof(receive));
            this.protection = protection;
            Action<ErrorCode, string> reportError = (_, reason) => error(reason);
            client = protection == null
                ? new KcpClient(connected, Receive, disconnected, reportError, CreateConfig())
                : new ProtectedKcpClient(connected, Receive, disconnected, reportError, protection);
        }

        public static KcpConfig CreateConfig(bool protectDatagrams = false) => new KcpConfig(DualMode: false,
            Mtu: protectDatagrams ? ProtectedKcpDatagrams.PayloadLimit : ProtectedKcpDatagrams.DatagramLimit,
            FastResend: protectDatagrams ? 2 : 0);

        /// <summary>无保护模式仅允许本机回环地址。受保护连接断开后应重新领取授权，并创建新的传输实例。</summary>
        public void Connect(string host, ushort port)
        {
            if (disposed || (protection != null && opened))
                throw new InvalidOperationException("Reconnect must use a fresh KCP transport grant.");
            if (protection == null && host != "127.0.0.1" && host != "::1")
                throw new InvalidOperationException("Unprotected KCP is limited to loopback fixtures.");
            opened = true;
            client.Connect(host, port);
        }
        /// <summary>在会话驱动线程持续调用，让底层收发数据并派发回调。即使玩家没有输入也要驱动。</summary>
        public void Tick() => client.Tick();

        // 调用方显式选择可靠或非可靠信道；协议头的通道标记须与实际发送通道一致，接收端才能按相同约定分发。
        public bool TrySend(ArraySegment<byte> packet, bool reliable)
        {
            if (!Connected || !VerifyChannel(packet, reliable))
                return false;
            client.Send(packet, reliable ? KcpChannel.Reliable : KcpChannel.Unreliable);
            return true;
        }

        /// <summary>核对包长、协议头和实际信道。通过此检查只说明格式匹配，身份验证由连接层负责。</summary>
        public static bool VerifyChannel(ArraySegment<byte> packet, bool reliable) =>
            packet.Array != null && packet.Count <= 1100 &&
            PacketHeader.TryRead(new ReadOnlySpan<byte>(packet.Array, packet.Offset, packet.Count), 1, out var header) &&
            reliable == ((header.Flags & PacketFlags.UnreliableSequenced) == 0);

        private void Receive(ArraySegment<byte> bytes, KcpChannel channel)
        {
            bool reliable = channel == KcpChannel.Reliable;
            if (VerifyChannel(bytes, reliable))
                receive(bytes, reliable);
        }

        public void Dispose()
        {
            if (disposed) return;
            disposed = true;
            try { client.Disconnect(); }
            finally { protection?.Dispose(); }
        }
    }
}
