using System;

namespace Horai
{
    [AttributeUsage(AttributeTargets.Assembly | AttributeTargets.Class | AttributeTargets.Struct)]
    public sealed class EnforceDeterminismAttribute : Attribute { }
}
