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
    private bool joining, baseline, ending;
    private uint activeTransfer;
    public readonly GameRule State=new GameRule();
    public bool Finished {get;private set;}
    public ulong FinalHash {get;private set;}
    public int FinalScore {get;private set;}
    public uint FinalStep {get;private set;}
    public bool Ready => !ending && !State.IsTerminal && Step<uint.MaxValue && baseline && client.Phase==SessionPhase.Online;
    public uint Step => client==null ? 0 : client.Session.Driver.ConfirmedStep;
    public ulong Hash => client.Session.Driver.StateHash();
    public ushort Generation => client==null ? (ushort)0 : client.Session.Generation;
    public int Recoveries {get;private set;}
    public int Repairs {get;private set;}

    public Player(int actor,int port) : this(actor,()=>new TcpLink(new TcpClient("127.0.0.1",port))) {}
    // 连接工厂每次都应返回新连接。更换网络实现时保留消息边界和通道标志。
    public Player(int actor,Func<IBattleLink> factory)
    {
        this.actor=actor;
        connect=factory;
    }

    // 以最新确认帧为基准提交一次加分，最多允许延后 40 步。返回成功只说明客户端接管了请求。
    public bool Play(int amount)
    {
        if(!Ready) return false;
        return client.TrySubmit(Step+1,(uint)Math.Min((ulong)Step+40,uint.MaxValue),1,amount,out _);
    }

    // Horai 可能在回调返回后复用缓冲区。示例先复制，让异步发送也能安全持有数据。
    private bool Send(ArraySegment<byte> bytes,bool reliable)
    {
        byte[] data=bytes.ToArray();
        if(PacketHeader.TryRead(data,1,out var header) && header.MessageType==RealtimeFrameWire.Repair) Repairs++;
        link.Send(reliable?Kind.Reliable:Kind.Realtime,data);
        return true;
    }

    // 断开只替换传输，保留原客户端的序号和待定输入。后续继续调用 Tick 才能重连。
    public void Drop()
    {
        link?.Dispose();
        link=null;
        joining=baseline=false;
        if(client!=null) client.Session.Disconnected(client.Session.ConnectionToken);
    }

    // 每次先收取有限数量的消息，再推进会话。这样即使积压了很多包，超时和追帧仍有机会执行。
    public void Tick()
    {
        if(Finished) return;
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
            if(client==null) return;
            // 默认没有启用结果日志，TryPeekResult 会返回 false。若接入同步结果日志，需先持久消费裁定再确认。
            while(client.TryPeekResult(out var request,out _))
                if(!client.AcknowledgeResult(request.Sequence)) throw new InvalidOperationException("裁定确认失败");
            if(!ending || !baseline || client.Phase!=SessionPhase.Online || Step<FinalStep) return;
            if(Step!=FinalStep || Hash!=FinalHash || State.Score!=FinalScore ||
                (!State.IsTerminal && Step!=uint.MaxValue)) throw new InvalidDataException("终局核验失败");
            Finished=client.PendingCount==0;
        }
        catch(Exception e) when(e is IOException || e is SocketException) { Drop(); }
    }

    private void Receive(Kind kind,byte[] bytes)
    {
        using var r=new BinaryReader(new MemoryStream(bytes));
        // 先核对远端规则契约。首次连接创建世界，重连沿用原世界和待定输入，等待权威快照纠正。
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
                // 握手成功后服务端主动发送首份快照。握手期间再次请求会多下载一份。
                client.Session.SnapshotRequested+=request=>{
                    if(!joining) link.Send(Kind.Fetch,Wire.Pack(w=>w.Write(request)));
                };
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
        // 外层检查传输字节是否完整，驱动还要检查规则加载后的状态哈希。两项检查保护的对象不同。
        if(kind==Kind.Snapshot)
        {
            uint id=r.ReadUInt32(), step=r.ReadUInt32(), crc=r.ReadUInt32();
            ulong hash=r.ReadUInt64();
            byte[] state=r.ReadBytes(GameRule.Size);
            if(state.Length!=GameRule.Size || SnapshotTransfer.Checksum(state)!=crc) throw new InvalidDataException();
            // 首次入局可以直接对齐基线。断线恢复须向本轮恢复请求交付分块，再由驱动补齐后续帧。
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
        else if(kind==Kind.SnapshotHeader)
        {
            if(!SnapshotWire.TryReadHeader(bytes,GameRule.Size,out long token,out var transfer,out ulong hash)
                || transfer.Length!=GameRule.Size) throw new InvalidDataException();
            if(token!=session.SnapshotToken || session.Phase!=SessionPhase.AwaitingSnapshot) return;
            if(!client.BeginVerifiedSnapshot(token,transfer,transfer.Step,hash)) throw new InvalidDataException();
            activeTransfer=transfer.Id;
            Recoveries++;
        }
        else if(kind==Kind.SnapshotChunk)
        {
            if(!SnapshotWire.TryReadChunk(bytes,out long token,out uint id,out int index,out var payload))
                throw new InvalidDataException();
            if(token!=session.SnapshotToken || session.Phase!=SessionPhase.Downloading || id!=activeTransfer) return;
            if(!session.Chunk(token,id,index,payload)) throw new InvalidDataException();
        }
        // 收到比赛结果时，最后一帧可能还在队列中。确认步追到 FinalStep 后再核对 FinalHash。
        else if(kind==Kind.End)
        {
            uint step=r.ReadUInt32();
            ulong hash=r.ReadUInt64();
            int score=r.ReadInt32();
            if(ending && (step!=FinalStep || hash!=FinalHash || score!=FinalScore))
                throw new InvalidDataException("终局冲突");
            FinalStep=step;
            FinalHash=hash;
            FinalScore=score;
            ending=true;
        }
        else if(kind==Kind.Digest) session.ObserveHash(session.ConnectionToken,r.ReadUInt32(),r.ReadUInt64());
        else if(kind==Kind.Reliable || kind==Kind.Realtime)
            session.Receive(session.ConnectionToken,bytes,kind==Kind.Reliable);
        else throw new InvalidDataException();
    }

    public void Dispose() { client?.Dispose(); link?.Dispose(); }
}
