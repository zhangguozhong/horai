using System;
using System.IO;
using System.Net.Sockets;

// 适配器交付完整消息。TCP 用长度恢复边界，Realtime 仍表示 Horai 的实时通道语义。
public enum Kind : byte { Join, Welcome, Reliable, Realtime, Snapshot, Fetch, Digest, End, SnapshotHeader, SnapshotChunk }
// 按完整消息收发。Read 返回 false 表示暂时没有完整消息，连接断开由异常通知上层。
public interface IBattleLink : IDisposable
{
    void Send(Kind kind, byte[] payload);
    bool Read(out Kind kind, out byte[] payload);
}

public sealed class TcpLink : IBattleLink
{
    private readonly TcpClient socket;
    private readonly NetworkStream stream;
    private readonly byte[] inbox = new byte[8195];
    private int used;
    public TcpLink(TcpClient client)
    {
        socket = client;
        socket.NoDelay = true;
        socket.SendTimeout = 500;
        stream = client.GetStream();
    }

    // 前缀由一个消息类型字节和两个小端长度字节组成，长度只计算消息体。
    public void Send(Kind kind, byte[] data)
    {
        if (data.Length > inbox.Length - 3) throw new InvalidDataException();
        var packet = new byte[data.Length+3];
        packet[0]=(byte)kind;
        packet[1]=(byte)data.Length;
        packet[2]=(byte)(data.Length>>8);
        data.CopyTo(packet,3);
        stream.Write(packet,0,packet.Length);
    }

    // 先收齐三字节前缀再读消息体。半包保留在 inbox，单次读取不会吞掉下一条消息。
    public bool Read(out Kind kind, out byte[] data)
    {
        kind=default;
        data=null;
        while (true)
        {
            int target = used<3 ? 3 : 3 + inbox[1] + (inbox[2]<<8);
            if (target>inbox.Length) throw new InvalidDataException();
            if (used==target)
            {
                kind=(Kind)inbox[0];
                data=inbox.AsSpan(3,used-3).ToArray();
                used=0;
                return true;
            }
            // 零超时轮询只判断当前是否可读。对端关闭也会触发可读，需由下方零字节读取识别。
            if (!socket.Client.Poll(0,SelectMode.SelectRead)) return false;
            int n=stream.Read(inbox,used,target-used);
            if(n==0) throw new EndOfStreamException();
            used+=n;
        }
    }
    public void Dispose() => socket.Dispose();
}

public static class Wire
{
    public static byte[] Pack(Action<BinaryWriter> write)
    {
        using var ms=new MemoryStream();
        using var writer=new BinaryWriter(ms);
        write(writer);
        return ms.ToArray();
    }
}
