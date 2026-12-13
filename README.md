# Horai 接入指南

Horai 为 Unity 客户端和 .NET 游戏服务器提供固定步帧同步。**已有项目可以沿用自己的登录、匹配、网络连接和游戏服务器，无需启动 Horai 示例服务器。**

客户端把操作交给 Horai 编码，通过现有连接发送。战斗服决定操作在哪一步执行，把有序命令广播给所有玩家，包括操作发起人。双方按相同的规则推进，Unity 从确认状态读取结果。

| 项目情况 | 接入入口 |
|---|---|
| 已有 Unity 客户端和网络管理器 | [安装核心包](#unity-客户端) → [接入收发与更新循环](#接入客户端网络) |
| 已有 .NET 游戏服务器 | [引用服务端代码](#net-游戏服务器) → [对接房间与广播](#接入游戏服务器) |
| 服务端使用其他语言 | [选择接入方式](#其他语言的服务器) |
| 想先在本机跑通一局 | [可选的双客户端示例](Templates/Battle/README.md) |

## 一次操作怎样到达双方

```mermaid
sequenceDiagram
    participant A as A 的对局管理器
    participant S as 项目战斗服
    participant B as B 的对局管理器
    A->>S: 网络层可靠发送 Submit，携带请求序号
    S-->>A: 只向提交者回传裁定
    alt 本次请求进入确认帧
        S->>S: Poll 提交有序命令和帧末状态
        S-->>A: Frame 和可靠进度
        S-->>B: 同一步 Frame 和可靠进度
        A->>A: Receive 后 Update，读取确认分数
        B->>B: Receive 后 Update，读取确认分数
    else 请求被拒绝
        A->>A: 结束等待，按裁定更新提示
        Note over S,B: 继续推进对局，不广播被拒绝的操作
    end
```

图中只画正常路径。裁定与确认帧可能跨信道乱序到达。A 不能凭一次发送成功或收到排队通知就修改分数，B 也无需收到 A 的私人回执。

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

### 可选的蓝牙辅助通道

仅在需要 macOS 13+ 近距离通信时添加。应用的 asmdef 引用 `Horai.Ble`，按[原生插件接入说明](Packages/com.horai.ble/README.md)编译、嵌入并签署动态库。房间发现、身份校验和初始密钥交付仍由原网络处理。不要向未支持的平台申请权限。未授权、蓝牙关闭或超出载荷上限时保留主链路。

```text
https://github.com/zhangguozhong/horai.git?path=/Packages/com.horai.ble#main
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
  <PackageReference Include="Horai" Version="[0.3.0]" />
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

    // 请求结束只用于清除等待标记。分数始终从规则状态读取。
    public void WatchResults(Action<RealtimeInputRequest, InputRuling> onResult)
        => Client.InputCompleted += onResult;

    public bool AddPoint(out uint sequence)
    {
        uint step = Client.Session.Driver.ConfirmedStep;
        sequence = 0;
        if (State.IsTerminal || Client.Phase != SessionPhase.Online || step == uint.MaxValue) return false;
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

创建客户端后只注册一次 `battle.WatchResults((input, ruling) => OnResult(input.Sequence, ruling.Disposition))`。由项目实现 OnResult，按原序号结束等待或显示失败。提交步用于检查接收范围，执行步由服务端确定。`Applied` 表示命令已进入相应确认步，规则还会检查参数和胜负条件，不代表一定加分。

**涉及资产时**，在首次提交前启用 `EnableResultJournal` 并检查返回值。业务侧用 `TryPeekResult` 取出结果，幂等持久化后才调用 `AcknowledgeResult`。后台日志模式使用 `TryQueueAcknowledgements`，继续 Update 等待落盘。默认模式直接接收完成事件，没有持久化结果队列。客户端确认不能替代服务端入账。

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

    // 每轮对每个房间只 Poll 一次，逐帧通知宿主向所有当前连接发送。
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
        if (n <= 0) throw new InvalidOperationException("确认帧不在历史窗口内");
        send(packet[..n], false);
        // 为便于接线，示例每步都发送进度。项目可以合并进度，但要覆盖最后一步。
        if (step == room.Step)
        {
            int size = room.WriteProgress(generation, packet);
            send(packet[..size], true);
        }
    }
}
```

1. **绑定**。调用 Create 后，对每条已认证连接调用 `room.Bind(actor, generation, peerContract)`，失败拒绝接入。首次用当前单调时间和真实占用情况调用 Tick，房间进入 Running 后才接纳操作。
2. **分流**。用 `PacketHeader.TryRead` 识别包类型并检查代次。Submit、Query、RecoveryQuery 交给 OnInput。Repair 单独处理，见下表。收到重复请求时沿用原序号。
3. **推进**。由服务器时钟定期调用 Tick，now 为单调递增的累计时间。broadcast 对每位玩家调用 SendFrame，包括发送者。即使没有玩家操作也要推进空帧。时间和帧号由服务器决定。
4. **收尾**。玩法可实现 `ITerminalRule.IsTerminal`，只根据快照能恢复的字段判断胜负。一次 Tick 追赶多步时，房间在首次满足条件的提交步停下。业务服务器通过 `room.CopyCommittedState` 读取完整状态，按唯一业务键幂等入账。继续轮询至保留期结束，期间允许重连和裁定查询。关闭后释放房间。

服务端的 send 应当按连接入队。队列已满或连接关闭时，由项目标记该连接需恢复，继续向其他连接发布。示例为清晰起见复制消息，实际项目可按连接复用缓冲。确认帧、进度交给 `Receive`，项目自定义的快照和哈希消息按下表单独处理。

如果需要记录每个中间步，可使用 `room.Poll(now, occupied, onCommitted)`。回调收到步号、只在本次调用有效的只读状态和哈希，不在回调中调用房间或发放奖励。回调抛错时该步已提交，需要从存储重新打开房间。

## 补帧与重连

上面的片段展示正常对局。接入长连接时还要处理以下路径。

| 场景 | 项目接入点 |
|---|---|
| 丢帧或缺失末帧 | 服务端定期用 WriteProgress 可靠发送封帧进度。收到 Repair 后核对连接、代次和信道，将包头后的载荷交给 TrySendRepairs，使用至少 PacketLimit 字节的临时缓冲并同步复制或发送。历史不足时返回一次 RepairUnavailable |
| 帧末校验 | 用已提交的步号调用 TryGetStateHash，仅在返回 true 时取该步哈希，通过认证信道发送。客户端调用 Session.ObserveHash，比较同帧确认态 |
| 连接中断 | 调用 Session.Disconnected 并继续 Tick。按 ConnectRequested 的令牌重新鉴权，服务端 Bind 更大代次，客户端调用 Client.Reconnect |
| 中途加入或恢复 | 宿主提供已授权的快照、帧号与对应哈希。首次在线加入可用 InstallVerifiedSnapshot。恢复时按 SnapshotRequested 令牌调用 BeginVerifiedSnapshot 和 Session.Chunk，追帧至 Online。做恢复验收时再等安装后的同帧哈希确认，已终局则核对最终步、哈希和结果。自定义传输可选用 SnapshotWire 编解码元信息和分块 |
| 服务器重启 | 用 HoraiRoom.Open 读取可信检查点。先按实际占用 Poll，再检查 ReadyForAdmission，按 LastGeneration 为对应席位分配更大的代次，绑定连接和下发快照。多节点部署还需由存储校验写入任期 |

重连时复用原客户端，保留原始请求序号。只有新连接认证通过才换代。先按连接令牌过滤迟到回调，再按恢复请求号与传输编号过滤旧分块。换代不会自动恢复项目的登录信息。遇到 `HistoryUnavailable` 时按原业务键查账，避免为同一笔业务生成新请求。

完整的消息分流可参考[服务端示例](Templates/Battle/Server/BattleServer.cs)和[客户端示例](Templates/Battle/Shared/Player.cs)。包含手牌、迷雾等隐藏信息的玩法应先按权限生成可见视图，不能把完整世界快照发送给无权读取的客户端。

想在同一台电脑上体验完整流程，参阅[本机双客户端启动教程](Templates/Battle/README.md)。

## 接入多通道与弱网处理

这些接口随 0.3.0 核心 `Horai.dll` 提供。只使用一种网络时可直接沿用原有发送方法。两个适配包均可选。开发分支联调请从同一检出目录用 **Add package from disk** 选择各包的 `package.json`，服务端从同一目录制包。只有对应版本合入主分支后才使用上面的 `#main` 地址。

### 传输与确认

1. 在网络层为同一会话代次、席位和逻辑流分配从 1 递增的序号。换代时先拒绝旧连接，再重建窗口，序号耗尽前换代。辅助链路临时断开无需清空窗口。
2. 每条链路各自实现 `IDatagramPath.TrySend`。返回前完成消费或复制，遇到背压或断开返回 false。调用 `MultiPath.Send(packet, primary, auxiliary)` 同步尝试两条路径。返回位标志只代表本地发送结果。每条路径须各自鉴权，同一操作携带相同业务序号。
3. 收包后先校验会话、代次、身份、长度及内容，再用共享的 `DeliveryWindow.Accept` 去重。该窗口覆盖最高已见序号和前 63 个序号。只保留最新状态的流传 false，允许迟到的独立事件传 true。需要严格顺序时，先缓存，再按连续前缀执行。不要把最高已见序号当作累计确认。
4. 对不能漏掉的操作，使用独立的 `InputOutbox<T>` 和 `AckPrefix`。接收方先检查能否可靠入队，入队成功再调用 `Mark`。仅将 `Through` 回传给 `Acknowledge`。在途序号跨度限制在 64 以内。队列满时保留旧操作，暂停提交或触发恢复。发送方用 `TryRead(0, ...)` 取最老未确认输入，按项目时钟随新包重带或单独重试，直到得到确认或进入恢复。裁定与结算另用业务幂等键。

以下方法由项目在更新循环内调用。`next` 和 `window` 须跨帧保留。时间单位为秒，`edge` 表示操作发生变化。

```csharp
static bool ShouldSend(double now, bool edge, ref double next)
    => Horai.InputDelivery.TrySchedule(now, 0.02, edge, ref next);

static bool FirstCopy(ref Horai.DeliveryWindow window, uint sequence)
    => window.Accept(sequence, allowLate: true) == Horai.SeqDecision.Accept;
```

### 播放与插值

为每条表现时间轴创建一次 `new Horai.PlaybackClock(stepMilliseconds: 10)`。10 毫秒是 100 Hz 的示例。每次调用 `clock.Advance(deltaSeconds, contiguousTail, available, brake, out int due)`，返回本次可显示的步数。队尾只计连续确认帧，`available` 包括已确认且尚未显示的历史。可用步不足时记下 `due - shown`。按顺序消费，禁止跳过缺帧。启用 `brake` 可在短暂缺包时放慢显示。

使用 `clock.Fraction` 在相邻已确认位置间插值，缺帧时停在最新位置。收到快照、切换场景或重连换代时清空旧表现历史并调用 `clock.Reset(startupSteps)`。插值结果不得写回规则或参与哈希。

### 诊断和本地回放

- 每局每条逻辑流创建一份 `NetworkTrace`，按本机单调微秒记录事件。通过 `TryElapsed` 计算同一序号的时间差，`Percentile` 对指定阶段的 Value 取最近秩分位数。导出要记录样本数与 `Overwritten`，覆盖后无法保证仍保留最早的发送记录。双端按局、席位和序号关联，不直接相减两台设备的本地时间。
- 测试使用 `ReplayLink<T>`。先用 `AdvanceTo` 设置虚拟微秒时间，再用 `Schedule` 注入延迟、丢包或重复，最后调用 `TryReceive`。载荷由调用方保持不可变。队列满时让测试失败，避免混入模拟丢包统计。可参考[丢失末包后的恢复示例](Verification/Recovery.cs)。
- 执行 `dotnet run -c Release --project Verification/Verify.csproj` 验证核心。可选蓝牙适配器在 macOS 上执行 `bash Packages/com.horai.ble/Native~/macOS/test.sh`，离线检查不申请蓝牙权限。
