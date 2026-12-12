using System;
using System.IO;
using System.Net.Sockets;
using Horai;

// 在同一线程驱动，不从网络回调直接修改规则状态。
public sealed class Player : IDisposable
{
    private readonly int actor;
    private readonly Func<IBattleLink> connect;
    private readonly System.Diagnostics.Stopwatch clock=System.Diagnostics.Stopwatch.StartNew();
    private double last;
    private IBattleLink link;
    private HoraiClient<GameRule> client;
    private bool joining, baseline;
    public readonly GameRule State=new GameRule();
    public bool Finished {get;private set;}
    public ulong FinalHash {get;private set;}
    public int FinalScore {get;private set;}
    public uint FinalStep {get;private set;}
    public bool Ready => !Finished && baseline && client.Phase==SessionPhase.Online;
    public uint Step => client==null ? 0 : client.Session.Driver.ConfirmedStep;
    public ulong Hash => client.Session.Driver.StateHash();
    public ushort Generation => client==null ? (ushort)0 : client.Session.Generation;
    public int Recoveries {get;private set;}
    public int Repairs {get;private set;}

    public Player(int actor,int port) : this(actor,()=>new TcpLink(new TcpClient("127.0.0.1",port))) {}
    public Player(int actor,Func<IBattleLink> factory)
    {
        this.actor=actor;
        connect=factory;
    }

    public bool Play(int amount)
    {
        if(!Ready) return false;
        return client.TrySubmit(Step+1,Step+40,1,amount,out _);
    }

    private bool Send(ArraySegment<byte> bytes,bool reliable)
    {
        byte[] data=bytes.ToArray();
        if(PacketHeader.TryRead(data,1,out var header) && header.MessageType==RealtimeFrameWire.Repair) Repairs++;
        link.Send(reliable?Kind.Reliable:Kind.Realtime,data);
        return true;
    }

    public void Drop()
    {
        link?.Dispose();
        link=null;
        joining=baseline=false;
        if(client!=null) client.Session.Disconnected(client.Session.ConnectionToken);
    }

    public void Tick()
    {
        double now=clock.Elapsed.TotalSeconds;
        double elapsed=now-last;
        last=now;
        try
        {
            if(link==null && (client==null || client.Phase==SessionPhase.Connecting))
            {
                link=connect();
                joining=true;
                link.Send(Kind.Join,Wire.Pack(w=>{w.Write(actor);w.Write("practice");w.Write(actor==0?"dev-A":"dev-B");w.Write(Game.Contract.Encode());}));
            }
            for(int i=0;i<64 && link!=null && link.Read(out var k,out var bytes);i++) Receive(k,bytes);
            client?.Update(now,elapsed);
            if(client!=null && (client.Phase==SessionPhase.Failed || client.Phase==SessionPhase.Closed))
                throw new InvalidOperationException(client.Session.LastError.ToString());
        }
        catch(Exception e) when(e is IOException || e is SocketException) { Drop(); }
    }

    private void Receive(Kind kind,byte[] bytes)
    {
        using var r=new BinaryReader(new MemoryStream(bytes));
        if(joining)
        {
            if(kind!=Kind.Welcome) throw new InvalidDataException();
            ushort generation=r.ReadUInt16();
            if(!SessionContract.TryDecode(r.ReadString(),out var remote) || !Game.Contract.Matches(remote))
                throw new InvalidDataException();
            var identity=new SessionIdentity("practice",actor.ToString(),"public",actor);
            if(client==null)
            {
                client=new HoraiClient<GameRule>(Game.Options,Game.Contract,remote,identity,generation,Send,State,
                    backgroundVerification:false);
                client.Session.SnapshotRequested+=_=>{ if(!joining) link.Send(Kind.Fetch,Array.Empty<byte>()); };
            }
            else
            {
                if(!client.Reconnect(client.Session.ConnectionToken,identity,remote,generation,Send).RecoveryStarted)
                    throw new InvalidOperationException("换代失败");
            }
            joining=false;
            return;
        }
        var session=client.Session;
        if(kind==Kind.Snapshot)
        {
            uint id=r.ReadUInt32(), step=r.ReadUInt32(), crc=r.ReadUInt32();
            ulong hash=r.ReadUInt64();
            byte[] state=r.ReadBytes(GameRule.Size);
            if(state.Length!=GameRule.Size || SnapshotTransfer.Checksum(state)!=crc) throw new InvalidDataException();
            if(client.Phase==SessionPhase.Online)
            {
                if(!client.InstallVerifiedSnapshot(session.ConnectionToken,step,state,hash))
                    throw new InvalidOperationException("初始状态不一致");
            }
            else
            {
                var transfer=new SnapshotTransfer(id,step,crc,state.Length,1);
                long token=session.SnapshotToken;
                if(!client.BeginVerifiedSnapshot(token,transfer,step,hash) || !session.Chunk(token,id,0,state))
                    throw new InvalidOperationException("快照恢复失败");
                Recoveries++;
            }
            baseline=true;
        }
        else if(kind==Kind.End)
        {
            FinalStep=r.ReadUInt32();
            FinalHash=r.ReadUInt64();
            FinalScore=r.ReadInt32();
            Finished=true;
        }
        else if(kind==Kind.Digest) session.ObserveHash(session.ConnectionToken,r.ReadUInt32(),r.ReadUInt64());
        else if(kind==Kind.Reliable || kind==Kind.Realtime)
            session.Receive(session.ConnectionToken,bytes,kind==Kind.Reliable);
        else throw new InvalidDataException();
    }

    public void Dispose() { client?.Dispose(); link?.Dispose(); }
}
