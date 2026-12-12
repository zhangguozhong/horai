using System.Text.Json;
using Horai.Server;

// 本机测试凭据仅演示绑定关系，不能用于公网。生产实现从已核验的大厅票据解析身份。
interface IBattleAuthenticator { bool Accept(int actor,string match,string credential); }
sealed class LocalLobby : IBattleAuthenticator
{
    public bool Accept(int actor,string match,string credential) =>
        match=="practice" && actor is 0 or 1 && credential==(actor==0?"dev-A":"dev-B");
}

// 一局一笔，重复提交完全相同的内容返回成功，冲突不能覆盖原结果。
record Result(string Match,uint Step,ulong Hash,int Score);
interface IBattleSettlement { bool Settle(Result result); }
interface IBattleStore : IRoomCheckpointStore,IBattleSettlement,IDisposable
{
    bool Exists {get;}
    ushort Next(int actor);
    Result? Award {get;}
}

// 单机文件示例，锁覆盖整个服务生命周期。代次先预留再绑定，异常退出可以跳号。
// 事务返回前强刷临时文件并同目录替换，演示进程崩溃恢复，不提供跨主机租约。
sealed class DiskStore : IBattleStore
{
    private readonly FileStream owner;
    private readonly string path;
    private record Record(long Revision,byte[] Image,ushort A,ushort B,Result? Award,int Credits);
    private Record current;
    public bool Exists => current.Revision!=0;
    public int Credits => current.Credits;
    public Result? Award => current.Award;

    public DiskStore(string directory)
    {
        Directory.CreateDirectory(directory);
        path=Path.Combine(directory,"practice.json");
        owner=File.Open(path+".lock",FileMode.OpenOrCreate,FileAccess.ReadWrite,FileShare.None);
        try
        {
            current=File.Exists(path)
                ? JsonSerializer.Deserialize<Record>(File.ReadAllBytes(path)) ?? throw new InvalidDataException()
                : new Record(0,[],0,0,null,0);
        }
        catch { owner.Dispose(); throw; }
    }

    private void Save(Record next)
    {
        ObjectDisposedException.ThrowIf(owner.SafeFileHandle.IsClosed,this);
        using(var tmp=File.Create(path+".tmp"))
        {
            JsonSerializer.Serialize(tmp,next);
            tmp.Flush(true);
        }
        File.Move(path+".tmp",path,true);
        current=next;
    }
    public byte[] Read(string match) => match=="practice" ? current.Image.ToArray() : throw new InvalidDataException();
    public bool TryCommit(string match,long expectedRevision,byte[] image)
    {
        if(match!="practice" || expectedRevision!=current.Revision) return false;
        Save(current with { Revision=checked(expectedRevision+1), Image=image.ToArray() });
        return true;
    }
    public ushort Next(int actor)
    {
        ushort next=checked((ushort)((actor==0?current.A:current.B)+1));
        Save(actor==0? current with { A=next } : current with { B=next });
        return next;
    }
    public bool Settle(Result result)
    {
        if(result.Match!="practice") return false;
        if(Award!=null) return Award==result;
        Save(current with { Award=result,Credits=checked(current.Credits+1) });
        Console.WriteLine($"CREDIT {result.Step} {result.Hash} {result.Score}");
        return true;
    }
    public void Dispose() => owner.Dispose();
}
