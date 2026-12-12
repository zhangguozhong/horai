using Horai.Server;

static class Rooms
{
    public static HoraiRoomOptions Settings() => new(Game.Contract,2,TimeSpan.FromSeconds(10),
        TimeSpan.FromMinutes(1),new HoraiInputLimits(10000,2,0),historySteps:64);

    public static HoraiRoom Start(IBattleStore store,bool occupied)
    {
        var room=store.Exists
            ? HoraiRoom.Open("practice",Settings(),store,()=>new GameRule())
            : Create("practice",store);
        room.Poll(TimeSpan.Zero,occupied);
        return room;
    }

    public static HoraiRoom Create(string id, IRoomCheckpointStore store) =>
        HoraiRoom.Create(id,Settings(),store,()=>new GameRule());
}

// 每局独占一个实例，仅限串行开发环境。返回独立字节，拒绝过期修订。
sealed class MemoryStore : IBattleStore
{
    readonly ushort[] generations=new ushort[2];
    public bool Exists => revision>0;
    public ushort Next(int actor) => checked(++generations[actor]);
    public Result? Award {get;private set;}
    public bool Settle(Result result) => (Award ??= result)==result;
    public void Dispose() {}
    private long revision;
    private byte[] bytes = [];
    public byte[] Read(string match) => bytes.ToArray();
    public bool TryCommit(string match,long expectedRevision,byte[] image)
    {
        if(expectedRevision!=revision) return false;
        bytes=image.ToArray();
        revision++;
        return true;
    }
}
