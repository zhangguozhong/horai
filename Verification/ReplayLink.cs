using System;
using Horai;

static partial class Verify
{
    static void TestReplayLink()
    {
        for(int run=0;run<2;run++)
        {
            var link = new ReplayLink<uint>(4);
            var ack = new AckPrefix();
            Check(link.Schedule(1,new LinkFault(524000)));
            Check(link.Schedule(2,new LinkFault(0,true)));
            Check(link.Schedule(3,new LinkFault(100,false,200)));
            Check(!link.Schedule(4,new LinkFault(100,false,200)));
            Check(link.Schedule(2,new LinkFault(100)));
            Check(!link.TryReceive(out _,out _));
            int n=0;
            foreach(long t in new long[]{100,300,524000})
            {
                link.AdvanceTo(t);
                while(link.TryReceive(out uint seq,out long at))
                {
                    Check(at==t && seq==new uint[]{3,2,3,1}[n]);
                    Check(ack.Mark(seq) == (n!=2));
                    n++;
                }
            }
            Check(n==4 && ack.Through==3 && link.Count==0);
        }
    }
}
