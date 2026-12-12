#nullable enable
using System;

namespace Horai
{
    public enum ConnectionPhase { Lobby, Handshake, Authentication }

    public sealed partial class HoraiMetrics
    {
        public RecoveryTiming RecoveryTiming { get; } = new RecoveryTiming();
    }

    /// <summary>
    /// 当前或最近一轮恢复，跨重试累计。端到端及阶段等待使用 Update 单调秒。
    /// 断线清理、同步 CRC 和安装使用 Stopwatch 实测，宿主子阶段由宿主上报。
    /// 这些细项可能包含在 Update 间隔内，不能直接加总为端到端时间。
    /// </summary>
    public sealed class RecoveryTiming
    {
        // 宿主时钟：首次断线通知前的两个重叠区间，未上报时不能把零值解释为瞬时发现。
        public bool HasDisconnectObservation { get; private set; }
        public double DisconnectDetectionSeconds { get; private set; }
        public double SilenceSeconds { get; private set; }
        public double DisconnectSeconds { get; internal set; }
        public double AdmissionWaitSeconds { get; internal set; }
        public double BackoffSeconds { get; private set; }
        public double ConnectSeconds { get; private set; }
        public double LobbySeconds { get; private set; }
        public double HandshakeSeconds { get; private set; }
        public double AuthenticationSeconds { get; private set; }
        public double AwaitingSnapshotSeconds { get; private set; }
        public double DownloadSeconds { get; private set; }
        public double VerifySeconds { get; internal set; }
        public double InstallSeconds { get; internal set; }
        public double CatchUpSeconds { get; private set; }
        public double EndToEndSeconds { get; private set; }
        // 成功完成追帧时检查进度和重建预测的同步耗时，不含异步输入裁定。
        public double ReconciliationSeconds { get; internal set; }
        // 仅在成功回到 Online 后有效，沿用会话 Update 时钟，不含宿主发现时间。
        public bool IsPlayable { get; private set; }
        public double PlayableSeconds => IsPlayable ? EndToEndSeconds : 0;
        private double start;
        private int reported;

        internal void Reset(double now)
        {
            start = now;
            IsPlayable = HasDisconnectObservation = false;
            DisconnectDetectionSeconds = SilenceSeconds = ReconciliationSeconds = 0;
            DisconnectSeconds = BackoffSeconds = AdmissionWaitSeconds = ConnectSeconds = 0;
            LobbySeconds = HandshakeSeconds = AuthenticationSeconds = 0;
            AwaitingSnapshotSeconds = DownloadSeconds = VerifySeconds = InstallSeconds = 0;
            CatchUpSeconds = EndToEndSeconds = 0;
        }

        internal void ObserveDisconnect(double detection, double silence)
        {
            if (HasDisconnectObservation || !(detection >= 0) || !(silence >= 0) ||
                double.IsInfinity(detection) || double.IsInfinity(silence)) return;
            HasDisconnectObservation = true;
            DisconnectDetectionSeconds = detection;
            SilenceSeconds = silence;
        }

        internal void MarkPlayable() => IsPlayable = true;

        internal void BeginAttempt() => reported = 0;

        internal bool Report(ConnectionPhase phase, double seconds)
        {
            if ((uint)phase > (uint)ConnectionPhase.Authentication || !(seconds >= 0) ||
                double.IsInfinity(seconds)) return false;
            int bit = 1 << (int)phase;
            if ((reported & bit) != 0) return false;
            reported |= bit;
            switch (phase)
            {
                case ConnectionPhase.Lobby: LobbySeconds += seconds; break;
                case ConnectionPhase.Handshake: HandshakeSeconds += seconds; break;
                case ConnectionPhase.Authentication: AuthenticationSeconds += seconds; break;
            }
            return true;
        }

        internal void Tick(SessionPhase phase, double now, double delta, bool verifying)
        {
            switch (phase)
            {
                case SessionPhase.WaitingForRecovery: AdmissionWaitSeconds += delta; break;
                case SessionPhase.Backoff: BackoffSeconds += delta; break;
                case SessionPhase.Connecting: ConnectSeconds += delta; break;
                case SessionPhase.AwaitingSnapshot: AwaitingSnapshotSeconds += delta; break;
                case SessionPhase.Downloading:
                    if (verifying) VerifySeconds += delta;
                    else DownloadSeconds += delta;
                    break;
                case SessionPhase.CatchingUp: CatchUpSeconds += delta; break;
                default: return;
            }
            EndToEndSeconds = now - start;
        }
    }

    public sealed partial class HoraiSession<TRule>
    {
        public const double RecoveryCacheIdleSeconds = 30;
        private double trimAfter = double.PositiveInfinity;
        public long RecoveryCacheBytes => recovery?.CachedBytes ?? 0;
        public long RecoveryActiveBytes => recovery?.ActiveBytes ?? 0;
        public long RecoveryPendingVerificationBytes => recovery?.PendingVerificationBytes ?? 0;

        /// <summary>释放闲置的恢复缓存。正在下载或仍由后台校验读取的数组单独计量。</summary>
        public void TrimRecoveryCache()
        {
            recovery?.Trim();
            trimAfter = double.PositiveInfinity;
        }

        // 宿主在鉴权成功前按当前连接令牌上报各阶段耗时，每次连接每阶段一次。
        public bool ReportConnectionPhase(long owner, ConnectionPhase phase, double seconds) =>
            Phase == SessionPhase.Connecting && owner == ConnectionToken &&
            Metrics.RecoveryTiming.Report(phase, seconds);
    }
}
