using System;

namespace Horai
{
    /// <summary>标出需要确定性检查的程序集或类型。规则检查依赖构建环境接入分析器，此标记本身不会修改运行行为。</summary>
    [AttributeUsage(AttributeTargets.Assembly | AttributeTargets.Class | AttributeTargets.Struct)]
    public sealed class EnforceDeterminismAttribute : Attribute { }
}
