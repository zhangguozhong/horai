using System;

namespace Horai
{
    public enum ReplayFinding
    {
        Match,
        BaselineMismatch,
        ReproducibleDifference,
        LiveDifferenceNotReproduced
    }

    public readonly struct ReplayIdentity
    {
        public readonly string BuildDigest, RuleVersion, ConfigDigest, InitialSnapshotDigest, InputStreamDigest;

        public ReplayIdentity(string build, string rules, string config, string initialSnapshot, string inputStream)
        {
            BuildDigest = build;
            RuleVersion = rules;
            ConfigDigest = config;
            InitialSnapshotDigest = initialSnapshot;
            InputStreamDigest = inputStream;
        }

        // 从构建到输入流依次核对，先排除回放材料本身不同，再判断是否发生规则分歧。
        internal string FirstMismatch(ReplayIdentity other)
        {
            if (string.IsNullOrEmpty(BuildDigest) || BuildDigest != other.BuildDigest) return nameof(BuildDigest);
            if (string.IsNullOrEmpty(RuleVersion) || RuleVersion != other.RuleVersion) return nameof(RuleVersion);
            if (string.IsNullOrEmpty(ConfigDigest) || ConfigDigest != other.ConfigDigest) return nameof(ConfigDigest);
            if (string.IsNullOrEmpty(InitialSnapshotDigest) || InitialSnapshotDigest != other.InitialSnapshotDigest)
                return nameof(InitialSnapshotDigest);
            return string.IsNullOrEmpty(InputStreamDigest) || InputStreamDigest != other.InputStreamDigest
                ? nameof(InputStreamDigest) : null;
        }
    }

    public readonly struct ReplayReport
    {
        public readonly ReplayFinding Finding;
        public readonly uint StartStep, LastComparedStep, FirstDifferenceStep;
        public readonly int FirstByteOffset;
        public readonly string Difference;
        public readonly byte ExpectedByte, ActualByte;

        internal ReplayReport(ReplayFinding finding, uint start, uint last, string difference = null,
            int offset = -1, byte expected = 0, byte actual = 0)
        {
            Finding = finding;
            StartStep = start;
            LastComparedStep = last;
            FirstDifferenceStep = finding == ReplayFinding.ReproducibleDifference ? last : 0;
            Difference = difference;
            FirstByteOffset = offset;
            ExpectedByte = expected;
            ActualByte = actual;
        }
    }

    public interface ISnapshotFieldMap
    {
        string FieldAt(int byteOffset);
    }

    [EnforceDeterminism]
    public static class ReplayForensicsRunner
    {
        // The rules are initialized from the same canonical starting state before replay.
        // 先比对构建、规则、配置、初始快照和输入流的身份，再逐步重放。身份不同与同一输入算出不同状态需要分别排查。
        /// <summary>在相同起点逐步复算。若现场异常没有重现，仍应保留当时的输入和快照继续排查。</summary>
        public static ReplayReport Compare(ReplayIdentity expectedIdentity, ReplayIdentity actualIdentity,
            IFixedStepRule expected, IFixedStepRule actual, uint checkpoint, ReadOnlySpan<ConfirmedFrame> frames,
            bool liveDigestMismatch = false)
        {
            string mismatch = expectedIdentity.FirstMismatch(actualIdentity);
            if (mismatch != null)
                return new ReplayReport(ReplayFinding.BaselineMismatch, checkpoint, checkpoint, mismatch);
            if (expected == null || actual == null)
                throw new ArgumentNullException(expected == null ? nameof(expected) : nameof(actual));
            if (ReferenceEquals(expected, actual))
                throw new ArgumentException("Replay requires two independent simulations.");
            if (expected.SnapshotSize != actual.SnapshotSize)
                return new ReplayReport(ReplayFinding.BaselineMismatch, checkpoint, checkpoint, "SnapshotSize");

            var left = new byte[expected.SnapshotSize];
            var right = new byte[actual.SnapshotSize];
            uint step = checkpoint;
            for (int i = -1; i < frames.Length; i++)
            {
                if (i >= 0)
                {
                    var frame = frames[i];
                    if (frame.Step != (ulong)step + 1)
                        throw new ArgumentException("Replay frames must be contiguous.", nameof(frames));

                    step = frame.Step;
                    expected.Step(step, frame.Commands);
                    actual.Step(step, frame.Commands);
                }
                expected.Save(left);
                actual.Save(right);
                for (int offset = 0; offset < left.Length; offset++)
                {
                    if (left[offset] == right[offset])
                        continue;

                    if (i < 0)
                        return new ReplayReport(ReplayFinding.BaselineMismatch, checkpoint, step, "StartingState",
                            offset, left[offset], right[offset]);

                    string field = (expected as ISnapshotFieldMap)?.FieldAt(offset);
                    return new ReplayReport(ReplayFinding.ReproducibleDifference, checkpoint, step,
                        field, offset, left[offset], right[offset]);
                }
            }
            var finding = liveDigestMismatch ? ReplayFinding.LiveDifferenceNotReproduced : ReplayFinding.Match;
            return new ReplayReport(finding, checkpoint, step);
        }
    }
}
