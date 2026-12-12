using System;

namespace Horai
{
    [EnforceDeterminism]
    public static class FPMath
    {
        public static readonly FP64 Pi = FP64.FromRaw(13493037705);
        public static readonly FP64 HalfPi = FP64.FromRaw(6746518852);
        public static readonly FP64 Tau = FP64.FromRaw(26986075409);

        // atan(2^-i), in Q31.32 radians, rounded to nearest and embedded at build time.
        // 将各轮旋转角预先量化成固定整数，避免在不同平台上调用浮点三角函数生成查表值。
        private static readonly long[] CordicAngles =
        {
            3373259426, 1991351318, 1052175346, 534100635, 268086748, 134174063, 67103403,
            33553749, 16777131, 8388597, 4194303, 2097152, 1048576, 524288, 262144, 131072,
            65536, 32768, 16384, 8192, 4096, 2048, 1024, 512, 256, 128, 64, 32, 16, 8, 4, 2, 1
        };

        public static FP64 Sin(FP64 angle) { SinCos(angle, out var sin, out _); return sin; }
        public static FP64 Cos(FP64 angle) { SinCos(angle, out _, out var cos); return cos; }

        /// <summary>输入为定点弧度。一次迭代过程同时求出正弦与余弦，两个值都需要时可避免重复计算。</summary>
        public static void SinCos(FP64 angle, out FP64 sin, out FP64 cos)
        {
            long z = angle.Raw % Tau.Raw;
            if (z > Pi.Raw) z -= Tau.Raw;
            if (z < -Pi.Raw) z += Tau.Raw;
            long x = 2608131496; // Reciprocal of the CORDIC gain.
            long y = 0;
            if (z > HalfPi.Raw) { x = -x; z -= Pi.Raw; }
            if (z < -HalfPi.Raw) { x = -x; z += Pi.Raw; }
            for (int i = 0; i < CordicAngles.Length; i++)
            {
                int sign = z >= 0 ? 1 : -1;
                long nextX = x - sign * (y >> i);
                y += sign * (x >> i);
                x = nextX;
                z -= sign * CordicAngles[i];
            }
            sin = FP64.FromRaw(y);
            cos = FP64.FromRaw(x);
        }

        /// <summary>按坐标所在象限求方向角，参数顺序为纵坐标、横坐标。零向量按约定返回零。</summary>
        public static FP64 Atan2(FP64 y, FP64 x)
        {
            if (x.Raw == 0)
                return y.Raw == 0 ? default : y.Raw > 0 ? HalfPi : -HalfPi;
            if (y.Raw == 0)
                return x.Raw < 0 ? Pi : default;

            long vx = x.Raw;
            long vy = y.Raw;
            const long high = 1L << 60;
            while (vx > high || vx < -high || vy > high || vy < -high)
            {
                vx /= 2;
                vy /= 2;
            }
            const long low = 1L << 50;
            while (vx < low && vx > -low && vy < low && vy > -low)
            {
                vx <<= 1;
                vy <<= 1;
            }
            long angle = 0;
            if (x.Raw < 0)
            {
                angle = y.Raw > 0 ? Pi.Raw : -Pi.Raw;
                vx = -vx;
                vy = -vy;
            }
            for (int i = 0; i < CordicAngles.Length && vy != 0; i++)
            {
                int sign = vy > 0 ? 1 : -1;
                long nextX = vx + sign * (vy >> i);
                vy -= sign * (vx >> i);
                vx = nextX;
                angle += sign * CordicAngles[i];
            }
            return FP64.FromRaw(angle);
        }

        // Floor(sqrt(raw << 32)) without floating point or heap allocation.
        /// <summary>求非负定点数的平方根。结果在原始整数精度上向下取整。</summary>
        public static FP64 Sqrt(FP64 value)
        {
            if (value.Raw < 0)
                throw new ArgumentOutOfRangeException(nameof(value));
            ulong targetHigh = (ulong)value.Raw >> 32;
            ulong targetLow = (ulong)value.Raw << 32;
            ulong result = 0;
            for (ulong bit = 1UL << 47; bit > 0; bit >>= 1)
            {
                ulong candidate = result | bit;
                FP64.MultiplyWide(candidate, candidate, out ulong high, out ulong low);
                if (high < targetHigh || (high == targetHigh && low <= targetLow))
                    result = candidate;
            }
            return FP64.FromRaw((long)result);
        }
    }
}
