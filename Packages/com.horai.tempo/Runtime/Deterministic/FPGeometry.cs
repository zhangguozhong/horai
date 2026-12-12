namespace Horai
{
    [EnforceDeterminism]
    public static class FPGeometry
    {
        public static bool Overlaps(FP64 firstMin, FP64 firstMax, FP64 secondMin, FP64 secondMax) =>
            firstMin <= secondMax && secondMin <= firstMax;

        public static bool ContainsPointOnCircle(FP64 x, FP64 y, FP64 radius) =>
            radius >= default(FP64) && x * x + y * y <= radius * radius;
    }
}
