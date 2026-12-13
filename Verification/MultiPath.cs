using System;
using Horai;

static partial class Verify
{
    sealed class Path : IDatagramPath
    {
        public bool Up;
        public int Count;
        public bool TrySend(ReadOnlySpan<byte> data) { Count++; return Up && data.Length == 1; }
    }

    static void TestMultiPath()
    {
        var a = new Path();
        var b = new Path { Up = true };
        Span<byte> data = stackalloc byte[1];
        Check(MultiPath.Send(data,a,b) == SentPaths.Auxiliary);
        a.Up = true;
        Check(MultiPath.Send(data,a,b) == (SentPaths)3);
        Check(MultiPath.Send(data,a,a) == SentPaths.Primary && a.Count == 3);
        var window = new DeliveryWindow();
        Check(window.Accept(0,true) != SeqDecision.Accept);
        Check(window.Accept(65,false) == SeqDecision.Accept);
        Check(window.Accept(2,false) != SeqDecision.Accept);
        Check(window.Accept(2,true) == SeqDecision.Accept);
        Check(window.Accept(2,true) == SeqDecision.DropDuplicate);
        Check(window.Accept(1,true) != SeqDecision.Accept);
        Check(window.Accept(uint.MaxValue,true) == SeqDecision.Accept);
        Check(window.Accept(1,true) != SeqDecision.Accept);
        long bytes = GC.GetAllocatedBytesForCurrentThread();
        for(int i=0;i<10000;i++) { MultiPath.Send(data,a,b); window.Accept(65,true); }
        Check(GC.GetAllocatedBytesForCurrentThread() == bytes);
    }
}
