using System;
using System.Globalization;

namespace Horai
{
    /// <summary>Exact compatibility requirement exchanged before admitting a peer.
    /// Identifiers and digests are case-sensitive ASCII tokens of 1–128 characters.
    /// Features are required bits and must match exactly.</summary>
    public sealed class SessionContract
    {
        private const int MaxTokenLength = 128;
        private const int MaxWireLength = 35 + 4 * MaxTokenLength + 7 + 5 + 10 + 10 + 3;
        private readonly string _wire;
        public const uint RecoveryEvidence = 1u << 27; // 与 VerifiedQueries 同时协商才启用恢复回执。
        // 完整请求查询包含对 SequenceConflict 裁定的支持。
        public const uint VerifiedQueries = 1u << 28;
        public const uint SequenceConflicts = 1u << 29;
        public const uint CapacityReasons = 1u << 30;
        public uint Features { get; }
        public int CommandsPerFrame { get; }
        public int SnapshotBytes { get; }
        public int TickRate { get; }
        public int VerificationInterval { get; } = 1;
        public byte Protocol { get; }

        public SessionContract(string framework, string rule, string ruleDigest, string configDigest,
            ushort snapshotVersion, int tickRate, uint features = 0, byte protocol = 1)
        {
            if (!ValidToken(framework)) throw new ArgumentException(nameof(framework));
            if (!ValidToken(rule)) throw new ArgumentException(nameof(rule));
            if (!ValidToken(ruleDigest)) throw new ArgumentException(nameof(ruleDigest));
            if (!ValidToken(configDigest)) throw new ArgumentException(nameof(configDigest));
            if (snapshotVersion == 0) throw new ArgumentOutOfRangeException(nameof(snapshotVersion));
            if (tickRate <= 0) throw new ArgumentOutOfRangeException(nameof(tickRate));
            if (protocol == 0) throw new ArgumentOutOfRangeException(nameof(protocol));
            Features = features;
            TickRate = tickRate;
            Protocol = protocol;
            _wire = FormattableString.Invariant(
                $"{framework},{rule},{ruleDigest},{configDigest},{snapshotVersion},{tickRate},{features},{protocol}");
        }

        // 旧八字段保持原样。新契约必须同时声明命令容量和快照大小，双方从实际运行配置生成。
        private SessionContract(SessionContract source, int capacity, int size, int verificationInterval)
        {
            if (capacity < 1 || capacity > RealtimeFrameWire.MaxCommands || size < 1)
                throw new ArgumentOutOfRangeException(nameof(capacity));
            if (verificationInterval < 1) throw new ArgumentOutOfRangeException(nameof(verificationInterval));
            VerificationInterval = verificationInterval;
            CommandsPerFrame = capacity;
            SnapshotBytes = size;
            TickRate = source.TickRate;
            Features = source.Features;
            Protocol = source.Protocol;
            var fields = source._wire.Split(',');
            _wire = string.Join(",", fields, 0, 8) + FormattableString.Invariant($",{capacity},{size}");
            // 默认逐帧校验沿用十字段，避免改变现有房间和输入日志的契约身份。
            if (verificationInterval != 1) _wire += FormattableString.Invariant($",{verificationInterval}");
        }

        public SessionContract Bind(HoraiOptions options, int snapshotBytes) =>
            Bind(options, snapshotBytes, VerificationInterval);

        /// <summary>将运行参数和规则快照布局绑定到握手契约。实例化会话前双方应交换各自的编码并核对。</summary>
        public SessionContract Bind(HoraiOptions options, int snapshotBytes, int verificationInterval)
        {
            if (options == null || Math.Abs(options.StepSeconds * TickRate - 1) > 1e-6)
                throw new ArgumentException("Tick mismatch.", nameof(options));
            return new SessionContract(this, options.CommandsPerFrame, snapshotBytes, verificationInterval);
        }

        public string Encode() => _wire;

        /// <summary>比较完整的协商结果。仅规则名称相同不足以保证容量、校验周期和可选协议能力兼容。</summary>
        public bool Matches(SessionContract other) => other != null && _wire == other._wire;

        /// <summary>解析对端发送的契约。解析成功只代表格式可识别，仍需比较本地契约并验证对端身份。</summary>
        public static bool TryDecode(string text, out SessionContract contract)
        {
            contract = null;
            if (string.IsNullOrEmpty(text) || text.Length > MaxWireLength) return false;
            var fields = text.Split(',');
            var culture = CultureInfo.InvariantCulture;
            if ((fields.Length != 8 && fields.Length != 10 && fields.Length != 11) || !ValidToken(fields[0]) || !ValidToken(fields[1]) ||
                !ValidToken(fields[2]) || !ValidToken(fields[3]) ||
                !ushort.TryParse(fields[4], NumberStyles.None, culture, out var snapshot) || snapshot == 0 ||
                !int.TryParse(fields[5], NumberStyles.None, culture, out var rate) || rate <= 0 ||
                !uint.TryParse(fields[6], NumberStyles.None, culture, out var features) ||
                !byte.TryParse(fields[7], NumberStyles.None, culture, out var protocol) || protocol == 0)
                return false;

            var parsed = new SessionContract(fields[0], fields[1], fields[2], fields[3], snapshot, rate, features, protocol);
            if (fields.Length >= 10)
            {
                if (!int.TryParse(fields[8], NumberStyles.None, culture, out int capacity) ||
                    !int.TryParse(fields[9], NumberStyles.None, culture, out int size) ||
                    capacity < 1 || capacity > RealtimeFrameWire.MaxCommands || size < 1) return false;
                int interval = 1;
                if (fields.Length == 11 &&
                    (!int.TryParse(fields[10], NumberStyles.None, culture, out interval) || interval <= 1)) return false;
                parsed = new SessionContract(parsed, capacity, size, interval);
            }
            // Numeric parsers also accept leading zeroes and trailing NULs.
            if (parsed.Encode() != text) return false;
            contract = parsed;
            return true;
        }

        private static bool ValidToken(string value)
        {
            if (string.IsNullOrEmpty(value) || value.Length > MaxTokenLength) return false;
            foreach (char c in value)
                if (!(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
                    "._+-:".IndexOf(c) >= 0)) return false;
            return true;
        }
    }
}
