using System;
using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
#if !NET8_0_OR_GREATER
using Org.BouncyCastle.Crypto;
using Org.BouncyCastle.Crypto.Engines;
using Org.BouncyCastle.Crypto.Modes;
using Org.BouncyCastle.Crypto.Parameters;
#endif

namespace Horai.NativeTransport
{
    public enum DatagramRejectReason : byte
    {
        None = 0,
        Format = 1,
        OutOfWindow = 2,
        Replay = 3,
        AuthFailed = 4
    }

    // Protects whole UDP datagrams, including KCP control bytes. One instance per
    // side of a fresh grant. Reconnect obtains a new grant and never resets a counter.
    public sealed class ProtectedKcpDatagrams : IDisposable
    {
        public const int DatagramLimit = 1200;
        // 计算可用载荷时要扣除版本号、授权标识、序号和认证标签的长度，单位为字节。
        public const int Overhead = 1 + 16 + 8 + 16;
        public const int PayloadLimit = DatagramLimit - Overhead;
        private const int HeaderBytes = 25;
        private const int TagBytes = 16;
        private readonly Guid grantId;
        private readonly byte[] outgoing, incoming;
#if NET8_0_OR_GREATER
        private readonly AesGcm outgoingCipher, incomingCipher;
#else
        private readonly GcmBlockCipher outgoingCipher, incomingCipher;
        private readonly byte[] outgoingNonce = new byte[12];
        private readonly byte[] incomingNonce = new byte[12];
        private readonly byte[] headerScratch = new byte[HeaderBytes];
        private readonly byte[] inputScratch = new byte[PayloadLimit + TagBytes];
        private readonly byte[] outputScratch = new byte[PayloadLimit + TagBytes];
#endif
        private ulong next, highest, received;
        private bool disposed;

        public long FormatDrops { get; private set; }
        public long OutOfWindowDrops { get; private set; }
        public long ReplayDrops { get; private set; }
        public long AuthFailDrops { get; private set; }

        public ProtectedKcpDatagrams(Guid grantId, ReadOnlySpan<byte> key, bool isServer)
        {
            if (grantId == Guid.Empty || key.Length != 32)
                throw new ArgumentException("Expected a fresh grant and 256-bit key.");
            this.grantId = grantId;
            outgoing = Create(key, isServer ? "server-to-client" : "client-to-server");
            try
            {
                incoming = Create(key, isServer ? "client-to-server" : "server-to-client");
#if NET8_0_OR_GREATER
                outgoingCipher = new AesGcm(outgoing, TagBytes);
                try { incomingCipher = new AesGcm(incoming, TagBytes); }
                catch { outgoingCipher.Dispose(); throw; }
#else
                outgoingCipher = new GcmBlockCipher(new AesEngine());
                outgoingCipher.Init(true, new AeadParameters(new KeyParameter(outgoing), TagBytes * 8, outgoingNonce));
                incomingCipher = new GcmBlockCipher(new AesEngine());
                incomingCipher.Init(false, new AeadParameters(new KeyParameter(incoming), TagBytes * 8, incomingNonce));
#endif
            }
            catch
            {
                CryptographicOperations.ZeroMemory(outgoing);
                if (incoming != null) CryptographicOperations.ZeroMemory(incoming);
                throw;
            }
        }

        private byte[] Create(ReadOnlySpan<byte> master, string direction)
        {
            byte[] secret = master.ToArray();
            try
            {
                using var hmac = new HMACSHA256(secret);
                return hmac.ComputeHash(Encoding.ASCII.GetBytes("BattleSync KCP v1 " + direction + " " + grantId.ToString("N")));
            }
            finally { CryptographicOperations.ZeroMemory(secret); }
        }

        // 使用本发送方向的密钥和计数器封装数据报。接收端按授权标识选取上下文，再验证完整性与重放窗口。
        public bool TryProtect(ReadOnlySpan<byte> payload, Span<byte> destination, out int written)
        {
            if (disposed) throw new ObjectDisposedException(nameof(ProtectedKcpDatagrams));
            written = 0;
            if (payload.Length == 0 || payload.Length > PayloadLimit || destination.Length < Overhead + payload.Length)
                return false;

            ulong sequence = checked(++next);
            destination[0] = 1;
            grantId.TryWriteBytes(destination.Slice(1, 16));
            BinaryPrimitives.WriteUInt64BigEndian(destination.Slice(17, 8), sequence);

#if NET8_0_OR_GREATER
            Span<byte> nonce = stackalloc byte[12];
            nonce.Slice(0, 4).Clear();
            destination.Slice(17, 8).CopyTo(nonce.Slice(4));
            outgoingCipher.Encrypt(nonce, payload, destination.Slice(HeaderBytes, payload.Length),
                destination.Slice(HeaderBytes + payload.Length, TagBytes), destination.Slice(0, HeaderBytes));
#else
            destination.Slice(17, 8).CopyTo(outgoingNonce.AsSpan(4));
            destination.Slice(0, HeaderBytes).CopyTo(headerScratch);
            payload.CopyTo(inputScratch);
            outgoingCipher.Init(true, new AeadParameters(null, TagBytes * 8, outgoingNonce, headerScratch));
            int produced = outgoingCipher.ProcessBytes(inputScratch, 0, payload.Length, outputScratch, 0);
            produced += outgoingCipher.DoFinal(outputScratch, produced);
            if (produced != payload.Length + TagBytes)
                throw new CryptographicException("Unexpected AES-GCM output length.");
            outputScratch.AsSpan(0, produced).CopyTo(destination.Slice(HeaderBytes, produced));
#endif
            written = Overhead + payload.Length;
            return true;
        }

        public byte[] Protect(ReadOnlySpan<byte> payload)
        {
            if (disposed) throw new ObjectDisposedException(nameof(ProtectedKcpDatagrams));
            if (payload.Length == 0 || payload.Length > PayloadLimit)
                throw new ArgumentOutOfRangeException(nameof(payload));

            byte[] wire = new byte[Overhead + payload.Length];
            TryProtect(payload, wire, out _);
            return wire;
        }

        /// <summary>从包头取出用于查找连接的标识。此时尚未验证数据报，不能据此更新连接状态。</summary>
        public static bool TryReadGrant(ReadOnlySpan<byte> wire, out Guid grant)
        {
            grant = default;
            if (wire.Length <= Overhead || wire.Length > DatagramLimit || wire[0] != 1)
                return false;
            grant = new Guid(wire.Slice(1, 16));
            return grant != Guid.Empty;
        }

        public bool TryOpen(ReadOnlySpan<byte> wire, Span<byte> destination, out int written) =>
            TryOpen(wire, destination, out written, out _);

        public bool TryOpen(ReadOnlySpan<byte> wire, Span<byte> destination, out int written, out DatagramRejectReason reason)
        {
            written = 0;
            reason = DatagramRejectReason.None;
            if (disposed || !TryReadGrant(wire, out var grant) || grant != grantId)
            {
                FormatDrops++;
                reason = DatagramRejectReason.Format;
                return false;
            }

            int payloadLength = wire.Length - Overhead;
            if (destination.Length < payloadLength)
            {
                FormatDrops++;
                reason = DatagramRejectReason.Format;
                return false;
            }

            ulong sequence = BinaryPrimitives.ReadUInt64BigEndian(wire.Slice(17, 8));
            if (sequence == 0)
            {
                FormatDrops++;
                reason = DatagramRejectReason.Format;
                return false;
            }

            ulong behind = sequence <= highest ? highest - sequence : 0;
            if (sequence <= highest)
            {
                if (behind >= 64)
                {
                    OutOfWindowDrops++;
                    reason = DatagramRejectReason.OutOfWindow;
                    return false;
                }
                if ((received & (1UL << (int)behind)) != 0)
                {
                    ReplayDrops++;
                    reason = DatagramRejectReason.Replay;
                    return false;
                }
            }

            Span<byte> plaintext = destination.Slice(0, payloadLength);
#if NET8_0_OR_GREATER
            Span<byte> nonce = stackalloc byte[12];
            nonce.Slice(0, 4).Clear();
            wire.Slice(17, 8).CopyTo(nonce.Slice(4));
            try
            {
                incomingCipher.Decrypt(nonce, wire.Slice(HeaderBytes, payloadLength),
                    wire.Slice(HeaderBytes + payloadLength, TagBytes), plaintext, wire.Slice(0, HeaderBytes));
            }
            catch (CryptographicException)
            {
                CryptographicOperations.ZeroMemory(plaintext);
                AuthFailDrops++;
                reason = DatagramRejectReason.AuthFailed;
                return false;
            }
#else
            wire.Slice(17, 8).CopyTo(incomingNonce.AsSpan(4));
            wire.Slice(0, HeaderBytes).CopyTo(headerScratch);
            int cipherAndTagLength = wire.Length - HeaderBytes;
            wire.Slice(HeaderBytes, cipherAndTagLength).CopyTo(inputScratch);
            try
            {
                incomingCipher.Init(false, new AeadParameters(null, TagBytes * 8, incomingNonce, headerScratch));
                int produced = incomingCipher.ProcessBytes(inputScratch, 0, cipherAndTagLength, outputScratch, 0);
                produced += incomingCipher.DoFinal(outputScratch, produced);
                if (produced != payloadLength)
                    throw new CryptographicException("Unexpected AES-GCM output length.");
                outputScratch.AsSpan(0, payloadLength).CopyTo(plaintext);
            }
            catch (InvalidCipherTextException)
            {
                CryptographicOperations.ZeroMemory(outputScratch.AsSpan(0, payloadLength));
                AuthFailDrops++;
                reason = DatagramRejectReason.AuthFailed;
                return false;
            }
#endif

            // Authentication precedes any update to the replay window.
            if (sequence > highest)
            {
                ulong distance = sequence - highest;
                received = (distance >= 64 ? 0 : received << (int)distance) | 1;
                highest = sequence;
            }
            else
                received |= 1UL << (int)behind;

            written = payloadLength;
            return true;
        }

        public bool TryOpen(ReadOnlySpan<byte> wire, out byte[] payload)
        {
            payload = Array.Empty<byte>();
            if (wire.Length <= Overhead || wire.Length > DatagramLimit)
                return TryOpen(wire, Span<byte>.Empty, out _, out _);

            var candidate = new byte[wire.Length - Overhead];
            if (!TryOpen(wire, candidate, out _, out _))
                return false;
            payload = candidate;
            return true;
        }

        public void Dispose()
        {
            if (disposed) return;
            disposed = true;
#if NET8_0_OR_GREATER
            outgoingCipher.Dispose();
            incomingCipher.Dispose();
#else
            CryptographicOperations.ZeroMemory(outgoingNonce);
            CryptographicOperations.ZeroMemory(incomingNonce);
            CryptographicOperations.ZeroMemory(headerScratch);
            CryptographicOperations.ZeroMemory(inputScratch);
            CryptographicOperations.ZeroMemory(outputScratch);
#endif
            CryptographicOperations.ZeroMemory(outgoing);
            CryptographicOperations.ZeroMemory(incoming);
        }
    }
}
