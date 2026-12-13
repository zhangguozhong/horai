using System;
using Horai;

static partial class Verify
{
    static void TestNetworkTrace()
    {
        var t = new NetworkTrace(7,4);
        t.Record(0,1,NetworkStage.Input);
        t.Record(10,1,NetworkStage.Sent);
        t.Record(20,1,NetworkStage.Sent);
        t.Record(70,1,NetworkStage.Ack,1,70);
        Check(t.TryElapsed(1,NetworkStage.Sent,NetworkStage.Ack,out long delta) && delta == 60);
        t.Record(100,2,NetworkStage.Ack,0,30);
        Check(!t.TryElapsed(1,NetworkStage.Input,NetworkStage.Ack,out _) && t.Overwritten == 1);
        Check(t.Percentile(NetworkStage.Ack,95,stackalloc int[4],out int n) == 70 && n == 2);
        long bytes=GC.GetAllocatedBytesForCurrentThread();
        for(int i=100;i<10100;i++) t.Record(i,1,NetworkStage.Wait);
        Check(bytes==GC.GetAllocatedBytesForCurrentThread());
    }
}
