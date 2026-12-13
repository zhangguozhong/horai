using System;
using System.Buffers.Binary;
using Horai;

static partial class Verify
{
    sealed class Pipe : IDatagramPath
    {
        public ReplayLink<uint> Link = new ReplayLink<uint>(256);
        public LinkFault Fault;
        public bool TrySend(ReadOnlySpan<byte> packet) =>
            Link.Schedule(BinaryPrimitives.ReadUInt32LittleEndian(packet), Fault);
    }

    static void TestRecovery()
    {
        var a = new Pipe();
        var b = new Pipe();
        var trace = new NetworkTrace(1,1024);
        var queue = new InputOutbox<uint>(64);
        var prefix = new AckPrefix();
        var accepted = new DeliveryWindow();
        var links = new[] { a, b };
        Span<byte> bytes = stackalloc byte[4];
        int applied = 0;
        double next = 0;
        for (long t = 0; t < 3000000; t += 10000)
        {
            foreach (var pipe in links) pipe.Link.AdvanceTo(t);
            bool send = InputDelivery.TrySchedule(t * .000001,.02,t == 10000,ref next);
            if (send && t <= 1000000)
            {
                Check(queue.TryAdd((uint)t,out uint id));
                trace.Record(t,id,NetworkStage.Input);
                BinaryPrimitives.WriteUInt32LittleEndian(bytes,id);
                a.Fault = new LinkFault(t % 524000 < 100000 ? 130000 : 10000,t >= 980000);
                b.Fault = new LinkFault(30000,id % 4 == 0 || t >= 980000,10000);
                Check(MultiPath.Send(bytes,a,b) == (SentPaths.Primary | SentPaths.Auxiliary));
            }
            // 最后一个输入两路都丢，不能依赖下一次按键携带它。
            if (t > 1000000 && t % 50000 == 0 && queue.TryRead(0,out uint retry,out _))
            {
                BinaryPrimitives.WriteUInt32LittleEndian(bytes,retry);
                a.Fault = new LinkFault(10000);
                Check(MultiPath.Send(bytes,a) == SentPaths.Primary);
            }
            foreach (var pipe in links)
            {
                while (pipe.Link.TryReceive(out uint seq,out _))
                {
                    if (accepted.Accept(seq,true) != SeqDecision.Accept) continue;
                    Check(prefix.Mark(seq));
                    trace.Record(t,seq,NetworkStage.Received);
                    applied++;
                    queue.Acknowledge(prefix.Through);
                }
            }
        }
        Check(applied == queue.LastSent && queue.Count == 0 && applied > 40);
        Check(trace.TryElapsed(queue.LastSent,NetworkStage.Input,NetworkStage.Received,out long elapsed)
            && elapsed >= 50000);
    }
}
