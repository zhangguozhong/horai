#nullable enable
using System;

namespace Horai
{
    // 宿主按自己的采样周期主动拉取。接收方应只复制值，不要在驱动线程执行网络 I/O。
    public interface IHoraiMetricsSink<T> where T : struct
    {
        void Record(in T sample);
    }

    public readonly struct ClientMetricsSnapshot
    {
        public readonly SessionPhase Phase;
        public readonly SessionError Error;
        public readonly ushort Generation;
        public readonly uint Confirmed, Predicted, Unverified;
        public readonly int Pending, Buffered, Rollbacks;
        public readonly long Repairs, Reconnects, Mismatches, Missed, Rejected, ExportFailures;
        public readonly double Rtt, JitterP95, Admission, Download, Verify, Install, CatchUp, Playable;

        internal ClientMetricsSnapshot(SessionPhase phase, SessionError error, ushort generation,
            int pending, HoraiMetrics m, long failures)
        {
            Phase = phase;
            Error = error;
            Generation = generation;
            Pending = pending;
            Confirmed = m.ConfirmedStep;
            Predicted = m.PredictedStep;
            Unverified = m.UnverifiedSteps;
            Buffered = m.BufferedSteps;
            Rollbacks = m.Rollbacks;
            Repairs = m.Repairs;
            Reconnects = m.Reconnects;
            Mismatches = m.Mismatches;
            Missed = m.MissedSamples;
            Rejected = m.RejectedPackets;
            ExportFailures = failures;
            Rtt = m.RttSeconds;
            JitterP95 = m.JitterP95Seconds;
            var timing = m.RecoveryTiming;
            Admission = timing.AdmissionWaitSeconds;
            Download = timing.DownloadSeconds;
            Verify = timing.VerifySeconds;
            Install = timing.InstallSeconds;
            CatchUp = timing.CatchUpSeconds;
            Playable = timing.PlayableSeconds;
        }
    }

    public sealed partial class HoraiSession<TRule>
    {
        private bool exportingMetrics;
        public long ExportFailures { get; private set; }

        // 仅在驱动线程调用。失败既不重试也不改变网络状态，防止观测故障制造断线。
        /// <summary>导出当前会话的一份指标快照。采集器抛出异常或在回调中再次导出时返回 false。</summary>
        public bool TryExportMetrics(IHoraiMetricsSink<ClientMetricsSnapshot> sink)
        {
            if (sink == null) throw new ArgumentNullException(nameof(sink));
            if (exportingMetrics) return false;
            exportingMetrics = true;
            try
            {
                var sample = new ClientMetricsSnapshot(Phase, LastError, Generation,
                    inputs?.PendingCount ?? 0, Metrics, ExportFailures);
                sink.Record(in sample);
                return true;
            }
            catch (Exception) { ExportFailures++; return false; }
            finally { exportingMetrics = false; }
        }
    }

    // 同一预算只采集一次，不能按会话重复相加。
    public readonly struct RecoveryBudgetSnapshot
    {
        public readonly int Active, Waiting;
        public readonly long PayloadBytes, RingBytes, Rejections, Starvations;
        internal RecoveryBudgetSnapshot(int active, int waiting, long payload, long ring, long rejections, long starvations)
        {
            Active = active;
            Waiting = waiting;
            PayloadBytes = payload;
            RingBytes = ring;
            Rejections = rejections;
            Starvations = starvations;
        }
    }
}
