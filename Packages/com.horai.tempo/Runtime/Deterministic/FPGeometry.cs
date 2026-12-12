namespace Horai
{
    [EnforceDeterminism]
    public static class FPGeometry
    {
        /// <summary>判断两个闭区间是否相交。端点相接也算相交，调用方应先保证各区间的最小值不大于最大值。</summary>
        public static bool Overlaps(FP64 firstMin, FP64 firstMax, FP64 secondMin, FP64 secondMax) =>
            firstMin <= secondMax && secondMin <= firstMax;

        /// <summary>坐标相对圆心给出，圆内和边界均返回真。比较平方距离可省去开方，使用前需保证平方不会溢出。</summary>
        public static bool ContainsPointOnCircle(FP64 x, FP64 y, FP64 radius) =>
            radius >= default(FP64) && x * x + y * y <= radius * radius;
    }
}
