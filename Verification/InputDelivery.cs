using System;
using Horai;

static partial class Verify
{
    static void TestInputDelivery()
    {
        double next=0;
        Check(InputDelivery.TrySchedule(0,.02,false,ref next));
        Check(!InputDelivery.TrySchedule(.01,.02,false,ref next));
        Check(InputDelivery.TrySchedule(.011,.02,true,ref next));
        Check(InputDelivery.TrySchedule(2,.02,false,ref next) && next == 2.02);
        var queue = new InputOutbox<int>(2);
        Check(queue.TryAdd(10,out uint one) && queue.TryAdd(20,out _));
        Check(!queue.TryAdd(30,out _) && !queue.Acknowledge(3));
        var ack = new AckPrefix();
        Check(!ack.Mark(65) && ack.Mark(2) && !ack.Mark(2) && ack.Through == 0);
        Check(queue.TryRead(0,out uint seq,out int value) && seq == one && value == 10);
        Check(ack.Mark(seq) && ack.Through == 2 && !ack.Mark(1));
        Check(queue.Acknowledge(ack.Through) && !queue.Acknowledge(2));
        Check(queue.TryAdd(30,out uint three) && three == 3 && queue.Count == 1);
        Check(ack.Mark(66) && !ack.Mark(67));
    }
}
