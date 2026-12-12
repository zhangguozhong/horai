using System;

namespace Horai
{
    // Signed Q31.32. Multiply/divide truncate toward zero; overflow throws.
    /// <summary>有符号 Q31.32 定点数。乘除法向零截断，溢出抛出异常。快照中保存原始整数，避免浮点转换。</summary>
    [EnforceDeterminism]
    public readonly struct FP64 : IEquatable<FP64>, IComparable<FP64>
    {
        public const long Scale = 1L << 32;
        public long Raw { get; }

        private FP64(long raw) => Raw = raw;

        /// <summary>从已经按 Scale 缩放的原始值恢复。普通整数应使用 FromInt，避免丢失缩放因子。</summary>
        public static FP64 FromRaw(long raw) => new FP64(raw);
        public static FP64 FromInt(int value) => new FP64((long)value << 32);
        /// <summary>用整数比构造小数。例如每秒 20 步时可用 FromRatio(1, 20) 表示步长。</summary>
        public static FP64 FromRatio(int numerator, int denominator) => FromInt(numerator) / FromInt(denominator);

        public static FP64 operator +(FP64 a, FP64 b) => new FP64(checked(a.Raw + b.Raw));
        public static FP64 operator -(FP64 a, FP64 b) => new FP64(checked(a.Raw - b.Raw));
        public static FP64 operator -(FP64 value) => new FP64(checked(-value.Raw));

        public static FP64 operator *(FP64 a, FP64 b)
        {
            // 先对绝对值做宽乘法。乘积包含两份小数位，右移 32 位恢复到一份，最后再附上符号。
            MultiplyWide(Magnitude(a.Raw), Magnitude(b.Raw), out ulong high, out ulong low);
            if (high >= 1UL << 32)
                throw new OverflowException();
            return Signed((high << 32) | (low >> 32), (a.Raw ^ b.Raw) < 0);
        }

        public static FP64 operator /(FP64 a, FP64 b)
        {
            ulong divisor = Magnitude(b.Raw);
            if (divisor == 0)
                throw new DivideByZeroException();

            // Divide the 96-bit unsigned numerator (raw << 32) by the raw divisor.
            // 除法需在被除数后补 32 个零位保留精度。分段计算避免直接左移造成高位丢失。
            ulong numerator = Magnitude(a.Raw);
            ulong remainder = numerator >> 32;
            if (remainder >= divisor)
                throw new OverflowException();

            ulong low = numerator << 32;
            ulong quotient = 0;
            for (int bit = 63; bit >= 0; bit--)
            {
                remainder = (remainder << 1) | ((low >> bit) & 1);
                if (remainder < divisor)
                    continue;
                remainder -= divisor;
                quotient |= 1UL << bit;
            }
            return Signed(quotient, (a.Raw ^ b.Raw) < 0);
        }

        private static ulong Magnitude(long value) =>
            value < 0 ? unchecked(0UL - (ulong)value) : (ulong)value;

        private static FP64 Signed(ulong magnitude, bool negative)
        {
            ulong limit = negative ? 1UL << 63 : (ulong)long.MaxValue;
            if (magnitude > limit)
                throw new OverflowException();
            return new FP64(negative ? unchecked((long)(0UL - magnitude)) : (long)magnitude);
        }

        internal static void MultiplyWide(ulong left, ulong right, out ulong high, out ulong low)
        {
            ulong a0 = unchecked((uint)left);
            ulong a1 = left >> 32;
            ulong b0 = unchecked((uint)right);
            ulong b1 = right >> 32;
            ulong lower = a0 * b0;
            ulong cross = a1 * b0 + (lower >> 32);
            ulong middle = a0 * b1 + unchecked((uint)cross);
            high = a1 * b1 + (cross >> 32) + (middle >> 32);
            low = (middle << 32) | unchecked((uint)lower);
        }

        public int CompareTo(FP64 other) => Raw.CompareTo(other.Raw);
        public bool Equals(FP64 other) => Raw == other.Raw;
        public override bool Equals(object obj) => obj is FP64 other && Equals(other);
        public override int GetHashCode() => unchecked((int)Raw ^ (int)(Raw >> 32));
        public static bool operator ==(FP64 a, FP64 b) => a.Equals(b);
        public static bool operator !=(FP64 a, FP64 b) => !a.Equals(b);
        public static bool operator <(FP64 a, FP64 b) => a.Raw < b.Raw;
        public static bool operator >(FP64 a, FP64 b) => a.Raw > b.Raw;
        public static bool operator <=(FP64 a, FP64 b) => a.Raw <= b.Raw;
        public static bool operator >=(FP64 a, FP64 b) => a.Raw >= b.Raw;
    }
}
