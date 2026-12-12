using System;
using System.IO;
using System.Net.Sockets;

// 适配器交付完整消息。TCP 用长度恢复边界，Realtime 仍表示 Horai 的实时通道语义。
public enum Kind : byte { Join, Welcome, Reliable, Realtime, Snapshot, Fetch, Digest, End }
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
