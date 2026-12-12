using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Horai;
using Horai.Server;

// 本地单房间宿主。所有房间调用都由 Tick 串行执行。
sealed class BattleServer : IDisposable
{
    // 每条连接独立维护玩家身份、连接代次、实时包序号和快照发送器。Actor 为负表示尚未通过鉴权。
    sealed class Peer(TcpClient socket) : IDisposable
    {
        public readonly IBattleLink Link=new TcpLink(socket);
        public int Actor=-1;
        public ushort Generation, Sequence;
        public readonly SingleInFlightSnapshotSender Sender=new(GameRule.Size,3,5);
        public void Dispose() { Sender.Dispose(); Link.Dispose(); }
    }
    readonly TcpListener listener;
    readonly List<Peer> peers=[];
    readonly Stopwatch clock=Stopwatch.StartNew();
    readonly IBattleStore store;
    readonly IBattleAuthenticator lobby=new LocalLobby();
    readonly SingleInFlightSnapshotSender inspection=new(GameRule.Size,2,5,GameRule.Size);
    readonly byte[] packet=new byte[RealtimeFrameWire.PacketLimit];
    readonly HoraiRoom room;
    public int Port => ((IPEndPoint)listener.LocalEndpoint).Port;
    public bool Closed => room.Phase==RoomPhase.Closed;
    public uint Step => room.Step;
    public ulong Hash => room.StateHash();

    public BattleServer(int port,string? path=null)
    {
        store=path==null ? new MemoryStore() : new DiskStore(path);
        room=Rooms.Start(store,false);
        CheckFinish();
        listener=new TcpListener(IPAddress.Loopback,port);
        listener.Start();
    }

    void Remove(Peer peer)
    {
        if(peers.Remove(peer)) peer.Dispose();
    }

    // 在同一轮串行处理里取得帧号、快照和哈希，避免发送过程中房间推进导致三者错位。
    void Snapshot(Peer p)
    {
        double now=clock.Elapsed.TotalSeconds;
        if(!room.TryBeginSnapshot(p.Sender,now,out var t)) throw new InvalidDataException();
        p.Link.Send(Kind.Snapshot,Wire.Pack(w=>{
            w.Write(t.Id); w.Write(t.Step); w.Write(t.Crc); w.Write(room.StateHash());
            for(int i=0;i<t.ChunkCount;i++) w.Write(p.Sender.ReadChunk(t.Id,i,now).ToArray());
        }));
        // 示例已把所有分块复制进独立消息，可以结束传输。异步零拷贝发送需要持有租约直到网络写完。
        p.Sender.Complete(t.Id);
    }

    // 未绑定时只接受加入请求。绑定后玩家身份来自连接，不能让输入包自行指定操作者。
    void Receive(Peer p,Kind kind,byte[] bytes)
    {
        if(p.Actor<0)
        {
            if(kind!=Kind.Join) throw new InvalidDataException();
            using var r=new BinaryReader(new MemoryStream(bytes));
            int actor=r.ReadInt32();
            if(!lobby.Accept(actor,r.ReadString(),r.ReadString()) || r.ReadString()!=Game.Contract.Encode()) throw new InvalidDataException();
            // 先预留新代次，再绑定到权威房间。中途失败可以跳号，但不能复用已发放的代次。
            ushort next=store.Next(actor);
            // 认证通过才进入占用状态，不能让新玩家提交到尚未恢复的空房间。
            if(store.Award==null && room.Phase is RoomPhase.Waiting or RoomPhase.Retained)
            {
                room.Poll(clock.Elapsed,true);
                if(!room.ReadyForAdmission) throw new InvalidDataException();
            }
            if(!room.Bind(actor,next,Game.Contract)) throw new InvalidDataException();
            foreach(var old in peers.Where(x=>x.Actor==actor).ToArray()) Remove(old);
            p.Actor=actor;
            p.Generation=next;
            p.Link.Send(Kind.Welcome,Wire.Pack(w=>{w.Write(next);w.Write(Game.Contract.Encode());}));
            Snapshot(p);
            if(store.Award!=null) End(p);
            return;
        }
        if(kind==Kind.Fetch) { Snapshot(p); return; }
        if(kind!=Kind.Reliable || !PacketHeader.TryRead(bytes,1,out var header) ||
            header.ConnectionGeneration!=p.Generation || header.Flags!=PacketFlags.ReliableOrdered)
            throw new InvalidDataException();
        // 补帧只重发已经封定的历史，不重新执行规则。历史已淘汰时明确通知对端改用快照。
        if(header.MessageType==RealtimeFrameWire.Repair)
        {
            if(!RealtimeFrameWire.TryReadRepairRange(bytes.AsSpan(PacketHeader.ByteSize),out var lo,out var hi))
                throw new InvalidDataException();
            // 步号上限仍是合法的最后一步。用更宽的游标避免遍历到末帧后绕回零。
            for(ulong i=lo;i<=hi;i++)
            {
                int n=room.WriteRepair((uint)i,p.Generation,packet);
                if(n==0) n=RealtimeFrameWire.WriteRepair(packet,p.Generation,(uint)i,true);
                p.Link.Send(Kind.Reliable,packet[..n]);
            }
            return;
        }
        if(store.Award!=null && header.MessageType==RealtimeInputWire.Submit) { End(p); return; }
        // 裁定只返回给提交者，双方真正执行的是 Tick 随后广播的确认帧。
        if(!room.TryWriteReply(p.Actor,bytes,true,packet,out int written)) throw new InvalidDataException();
        p.Link.Send(Kind.Reliable,packet[..written]);
    }

    // 例局在第三次有效操作时停止。重启先从已提交状态重新推导，覆盖提交后、结算前退出的窗口。
    void CheckFinish()
    {
        if(Step==0 && store.Award==null) return;
        var now=clock.Elapsed.TotalSeconds;
        if(!room.TryBeginSnapshot(inspection,now,out var t)) throw new InvalidOperationException();
        var rule=new GameRule();
        rule.Load(inspection.ReadChunk(t.Id,0,now).Span);
        inspection.Complete(t.Id);
        if(store.Award!=null && rule.Count<3) throw new InvalidDataException("终局与检查点不一致");
        if(rule.Count>=3 && !store.Settle(new Result("practice",Step,Hash,rule.Score)))
            throw new InvalidDataException("终局记录冲突");
    }

    // 向客户端重复发送同一份已保存的结果，不在发送时再次入账。
    void End(Peer p)
    {
        var result=store.Award!;
        p.Link.Send(Kind.End,Wire.Pack(w=>{
            w.Write(result.Step); w.Write(result.Hash); w.Write(result.Score);
        }));
    }

    public void Tick()
    {
        if(listener.Pending() && peers.Count<8) peers.Add(new Peer(listener.AcceptTcpClient()));
        foreach(var p in peers.ToArray())
        {
            if(!peers.Contains(p)) continue;
            try
            {
                for(int i=0;i<16 && p.Link.Read(out var kind,out var data);i++) Receive(p,kind,data);
            }
            catch(Exception e) when(e is IOException or SocketException or InvalidDataException or FormatException)
            { if(room.NeedsReload) throw; Remove(p); }
        }
        if(Closed || store.Award!=null) return;
        if(Step==0 && room.Phase==RoomPhase.Waiting && !peers.Any(p=>p.Actor>=0)) return;
        // 一次轮询可能封出零帧或多帧。记住旧进度，对每条连接逐步发布差集，不能只发最后一帧。
        uint before=Step;
        room.Poll(clock.Elapsed,peers.Any(p=>p.Actor>=0));
        if(Closed) return;
        if(Step!=before) CheckFinish();
        foreach(var p in peers.Where(p=>p.Actor>=0).ToArray())
        {
            try
            {
                for(ulong i=(ulong)before+1;i<=Step;i++)
                {
                    // 同一确认帧的命令顺序对所有人一致。代次和传输序号属于各自连接，因此需要分别编码。
                    int n=room.WriteFrame((uint)i,p.Generation,++p.Sequence,packet);
                    p.Link.Send(Kind.Realtime,packet[..n]);
                    if(room.TryGetStateHash((uint)i,out var hash))
                        p.Link.Send(Kind.Digest,Wire.Pack(w=>{ w.Write((uint)i); w.Write(hash); }));
                }
                if(Step!=before) p.Link.Send(Kind.Reliable,packet[..room.WriteProgress(p.Generation,packet)]);
                if(store.Award!=null) End(p);
            }
            catch(Exception e) when(e is IOException or SocketException) { Remove(p); }
        }
    }

    public void Dispose()
    {
        foreach(var p in peers) p.Dispose();
        listener.Stop();
        room.Dispose();
        inspection.Dispose();
        store.Dispose();
    }
}
