# Horai 接入指南

Horai 为 Unity 客户端和 .NET 游戏服务器提供固定步帧同步。**已有项目可以沿用自己的登录、匹配、网络连接和游戏服务器，无需启动 Horai 示例服务器。**

客户端把操作交给 Horai 编码，通过现有连接发送。战斗服决定操作在哪一步执行，把有序命令广播给所有玩家，包括操作发起人。双方按相同的规则推进，Unity 从确认状态读取结果。

| 项目情况 | 接入入口 |
|---|---|
| 已有 Unity 客户端和网络管理器 | [安装核心包](#unity-客户端) → [接入收发与更新循环](#接入客户端网络) |
| 已有 .NET 游戏服务器 | [引用服务端代码](#net-游戏服务器) → [对接房间与广播](#接入游戏服务器) |
| 服务端使用其他语言 | [选择接入方式](#其他语言的服务器) |
| 想先在本机跑通一局 | [可选的双客户端示例](Templates/Battle/README.md) |

## 安装

### Unity 客户端

准备 Unity 2022.3 和 Git。在 **Window → Package Manager → + → Add package from git URL** 中输入以下地址。

```text
https://github.com/zhangguozhong/horai.git?path=/Packages/com.horai.tempo#main
```

项目使用 asmdef 时，业务程序集引用 `Horai`。客户端不要启用 `BATTLESYNC_INCLUDE_SERVER`。

**可选的 KCP 扩展**。已有传输层可以跳过此项。需要 KCP 时，先安装核心包，再安装下方扩展。扩展不自动引用，使用它的 asmdef 需显式引用 `Horai.NativeTransport` 并排除 WebGL。

```text
https://github.com/zhangguozhong/horai.git?path=/Packages/com.horai.kcp#main
```

### .NET 游戏服务器

在仓库根目录用 .NET 8 SDK 构建 NuGet 包，或从团队已有的包源获取同版本的 Horai。只有负责制包的一方需要检出仓库。

```bash
dotnet pack Packages/com.horai.tempo/DotNet~/Horai.csproj -c Release -o ./feed
```

把生成的 feed 目录作为本地 NuGet 源加入项目配置，保留项目已有的其他源。在现有战斗服的 .csproj 中加入以下配置，再执行 `dotnet restore` 和 `dotnet build`。启用该属性后，包内的服务端源码会编入宿主项目。

```xml
<PropertyGroup>
  <HoraiIncludeServer>true</HoraiIncludeServer>
</PropertyGroup>
<ItemGroup>
  <PackageReference Include="Horai" Version="0.1.0" />
</ItemGroup>
```

发布时，将 Unity Git URL 的 `#main` 替换为与服务端制包一致的完整提交号。避免不同源码版本共用同一 NuGet 版本。

### 其他语言的服务器

Java、Go 等后端可以继续处理账号、匹配和结算，把实时对局交给使用 Horai 的 .NET 战斗服务。若直接接入已有帧同步服务器，需要实现兼容的[消息编码与会话契约](Packages/com.horai.tempo/Runtime/Protocol)、输入裁定、封帧、历史补发和恢复，并验证双端规则一致。目前仓库提供 C# 实现。

## 双方先约定什么

下例演示从第 0 步开始的双人公开对局，双方共享完整世界。可将 [GameRule.cs](Templates/Battle/Shared/GameRule.cs) 单独加入两端的共享代码，直接使用其中的 `GameRule`、`Game.Options` 和 `Game.Contract`。不需要引用模板的网络或服务器工程。

1. 游戏服务器完成鉴权和匹配，分配对局 ID、玩家身份、可见范围、玩家槽位和非零连接代次。服务端从已认证连接查找玩家槽位。
2. 双方交换 `Game.Contract.Encode()`，用 `SessionContract.TryDecode` 解析对方契约。规则、配置、步频、快照格式、容量和功能位必须匹配。正式项目将示例摘要换成真实版本摘要。
3. 每个客户端和服务端各自创建独立的规则实例。示例每秒推进 20 步，动作 1 的参数为加分值。自己的玩法实现 `IFixedStepRule`，用 `Step` 处理有序命令，`Save` 和 `Load` 保存、恢复完整逻辑状态。

## 接入客户端网络

下面的 `BattleClient` 由项目的对局管理器持有。构造时传入鉴权后的身份、服务器契约、连接代次和已有网络的发送函数。发送函数签名为 `bool Send(byte[] packet, bool reliable)`，返回值表示本地网络层是否接收了该消息。

```csharp
using System;
using Horai;

public sealed class BattleClient : IDisposable
{
    public readonly GameRule State = new GameRule();
    public readonly HoraiClient<GameRule> Client;

    public BattleClient(SessionIdentity identity, SessionContract server,
                        ushort generation, Func<byte[], bool, bool> send)
    {
        Client = new HoraiClient<GameRule>(
            Game.Options, Game.Contract, server, identity, generation,
            (packet, reliable) => send(packet.ToArray(), reliable), State);
    }

    public bool AddPoint(out uint sequence)
    {
        uint step = Client.Session.Driver.ConfirmedStep;
        sequence = 0;
        if (step == uint.MaxValue) return false;
        uint expiry = (uint)Math.Min((ulong)step + 40, uint.MaxValue);
        return Client.TrySubmit(step + 1, expiry, 1, 1, out sequence);
    }

    public bool Receive(long owner, byte[] packet, bool reliable) =>
        Client.Session.Receive(owner, new ArraySegment<byte>(packet), reliable);

    public void Tick(double now, double elapsed) => Client.Update(now, elapsed);
    public void Dispose() => Client.Dispose();
}
```

例如，项目已有符合上述签名的发送方法 `network.Send`，鉴权成功后可调用 `var battle = new BattleClient(identity, serverContract, generation, network.Send);`。其中 identity 由服务端确认的局号、玩家标识、可见范围和槽位构造，例如 `new SessionIdentity(matchId, playerId, visibility, actor)`。

| 项目入口 | 接入动作 |
|---|---|
| 网络发送 | 将完整包放入现有业务消息体。保留 reliable 标志和包边界。示例复制借用的发送缓冲，异步发送也可用有明确归还时机的缓冲池 |
| 网络接收 | 解开项目外层消息，复制仍需使用的字节，排入驱动线程。调用 Receive 时传入该连接建立时捕获的 ConnectionToken，首次为 0。不要给旧包补上新令牌 |
| Unity Update | 先处理接收队列，再调用一次 `battle.Tick(Time.realtimeSinceStartupAsDouble, Time.unscaledDeltaTime)`。断线期间继续驱动，退出对局时 Dispose |
| 按钮与显示 | 点击一次调用 `battle.AddPoint(out var seq)`。返回 true 只表示请求已接管。显示分数读 `battle.State.Score`，不要在点击、回执和确认帧中重复加分 |

可靠通道承载操作、裁定、进度和补帧。实时确认帧使用不可靠有序通道。TCP 或 WebSocket 可以传递这两类逻辑消息，仍要保留标志，并处理消息边界和队头阻塞。已有网络层需负责鉴权、传输保护和连接生命周期。

## 接入游戏服务器

每局由同一线程或串行队列管理一个 `HoraiRoom`。下例使用项目提供的 [IRoomCheckpointStore](Packages/com.horai.tempo/Server/CommittedRoom.cs)。每次写入需校验预期修订号，成功持久化后才能返回成功。

```csharp
using System;
using Horai;
using Horai.Server;

public static class BattleHost
{
    public static HoraiRoom Create(string matchId, IRoomCheckpointStore store)
    {
        var settings = new HoraiRoomOptions(Game.Contract, 2,
            TimeSpan.FromSeconds(10), TimeSpan.FromMinutes(1));
        return HoraiRoom.Create(matchId, settings, store, () => new GameRule());
    }

    // 收到 Submit 或 Query 类消息时，只向原连接发送裁定。
    public static bool OnInput(HoraiRoom room, int actor, byte[] request,
                               bool reliable, Action<byte[], bool> send)
    {
        var reply = new byte[RealtimeInputWire.RecoveryRulingPacketBytes];
        if (!room.TryWriteReply(actor, request, reliable, reply, out int n))
            return false;
        send(reply[..n], true);
        return true;
    }

    // 每局只 Poll 一次，逐帧通知宿主向所有当前连接发送。
    public static void Tick(HoraiRoom room, TimeSpan now, bool occupied,
                            Action<uint> broadcast)
    {
        uint previous = room.Step;
        room.Poll(now, occupied);
        if (room.Phase == RoomPhase.Closed) return;
        for (ulong i = (ulong)previous + 1; i <= room.Step; i++)
            broadcast((uint)i);
    }

    // 对每条连接单独编码，sequence 由该连接维护。
    public static void SendFrame(HoraiRoom room, uint step, ushort generation,
                                 ushort sequence, Action<byte[], bool> send)
    {
        var packet = new byte[RealtimeFrameWire.PacketLimit];
        int n = room.WriteFrame(step, generation, sequence, packet);
        if (n > 0) send(packet[..n], false);
    }
}
```

1. **绑定**。调用 Create 后，对每条已认证连接调用 `room.Bind(actor, generation, peerContract)`，失败拒绝接入。首次用当前单调时间和真实占用情况调用 Tick，房间进入 Running 后才接纳操作。
2. **分流**。用 `PacketHeader.TryRead` 识别包类型并检查代次。Submit、Query、RecoveryQuery 交给 OnInput。Repair 单独处理，见下表。收到重复请求时沿用原序号。
3. **推进**。由服务器时钟定期调用 Tick，now 为单调递增的累计时间。broadcast 对每位玩家调用 SendFrame，包括发送者。即使没有玩家操作也要推进空帧。时间和帧号由服务器决定。
4. **收尾**。无人在线时继续轮询排空。比赛结果和奖励由业务服务器按唯一业务键幂等入账。关闭后释放房间。

## 补帧与重连

上面的片段展示正常对局。接入长连接时还要处理以下路径。

| 场景 | 项目接入点 |
|---|---|
| 丢帧或缺失末帧 | 服务端定期用 WriteProgress 可靠发送封帧进度。收到 Repair 后用 TryReadRepairRange 解析区间，对每步调用 WriteRepair 可靠补发。历史不足时返回 RepairUnavailable |
| 帧末校验 | 取 TryGetStateHash 返回的实际采样帧和哈希，通过认证信道发送。客户端调用 Session.ObserveHash，比较同帧确认态 |
| 连接中断 | 调用 Session.Disconnected 并继续 Tick。按 ConnectRequested 的令牌重新鉴权，服务端 Bind 更大代次，客户端调用 Client.Reconnect |
| 中途加入或恢复 | 宿主提供已授权的快照、帧号与对应哈希。首次在线加入可用 InstallVerifiedSnapshot。恢复时按 SnapshotRequested 令牌调用 BeginVerifiedSnapshot 和 Session.Chunk，追帧至 Online |
| 服务器重启 | 用 HoraiRoom.Open 读取可信检查点。先按实际占用 Poll，再检查 ReadyForAdmission、绑定连接和下发快照。多节点部署还需由存储校验写入任期 |

完整的消息分流可参考[服务端示例](Templates/Battle/Server/BattleServer.cs)和[客户端示例](Templates/Battle/Shared/Player.cs)。包含手牌、迷雾等隐藏信息的玩法应先按权限生成可见视图，不能把完整世界快照发送给无权读取的客户端。

想在同一台电脑上体验完整流程，参阅[本机双客户端启动教程](Templates/Battle/README.md)。
