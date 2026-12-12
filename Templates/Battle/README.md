# 本机双客户端示例

没有现成战斗服，或者想先跑一局时，可以用这个模板。在同一台电脑上运行一个 .NET 服务、一个 Unity 编辑器客户端和一个桌面 Player。已有游戏服务器的项目可直接阅读[项目接入指南](../../README.md)。

## 1. 启动本地 .NET 服务

准备 .NET 8 SDK 和 Git，在终端执行以下命令。首次运行会从仓库源码生成本地 NuGet 包。

```bash
git clone https://github.com/zhangguozhong/horai.git
cd horai
dotnet pack Packages/com.horai.tempo/DotNet~/Horai.csproj -c Release -o ./feed
dotnet restore Templates/Battle --source ./feed --packages ./cache
dotnet run --project Templates/Battle --no-restore
```

保持终端运行。默认服务只监听本机 `127.0.0.1:17320`，退出后丢弃内存状态。需要跨进程恢复时，可用下面的命令指定独立存储目录。新比赛需要换一个空目录。

```bash
dotnet run --project Templates/Battle --no-restore -- 17320 ./data
```

## 2. 连接两个 Unity 客户端

先按[核心包安装说明](../../README.md#unity-客户端)在 Unity 2022.3 工程中安装 Horai。这个示例通过 TCP 连接，无需 KCP 扩展。

将 `Templates/Battle/Shared` 复制到 Unity 工程的 `Assets` 目录。在场景里创建空物体，挂载以下 `BattleEntry.cs`。在 Inspector 中设置玩家编号，一个客户端用 0，另一个用 1。

```csharp
using UnityEngine;

public sealed class BattleEntry : MonoBehaviour
{
    [Range(0, 1)] public int actor;
    private Player player;

    void Start()
    {
        Application.runInBackground = true;
        player = new Player(actor, 17320);
    }

    void Update() => player.Tick();

    public void AddPoint()
    {
        if (player.Ready) player.Play(1);
    }

    public void Reconnect() => player.Drop();

    void OnDestroy() => player?.Dispose();
}
```

将按钮的 OnClick 绑定到 AddPoint。先用编号 0 构建并启动一个桌面 Player，再在编辑器中用编号 1 运行。两端从 `player.State.Score` 读取确认分数。三次有效操作后，通过 `player.Finished` 和 `player.FinalScore` 读取终局。调用 Reconnect 后继续 Tick 以便自动重连。

## 3. 接入自己的项目

- **共用规则**　修改 `Shared/GameRule.cs` 的命令、Step、Save 和 Load。确保客户端和服务端使用同一份规则、配置和快照格式。发布时把 Unity Git URL 中的 main 换成与服务端构建一致的提交号。
- **游戏网络**　实现 `IBattleLink`，向 Player 传入连接工厂，并在服务端替换 TcpLink。保留消息边界及可靠、实时通道语义。正式环境使用异步收发并在驱动线程处理消息。
- **业务服务**　在 `Server/Business.cs` 对接身份、存储和结算，在 `Server/BattleServer.cs` 绑定实际实现。模板使用公开的本机开发凭据和单机存储，只能本地运行。部署前接入可信鉴权、受保护传输及幂等账本。

## 4. 排查连接问题

- 连接不上时，先检查终端是否显示 `Listening on 127.0.0.1:17320`。更改端口时同步修改两个客户端的 Player 构造参数。
- 一个客户端被另一个挤下线时，检查两个实例的 actor 是否分别为 0 和 1。相同槽位再次连接会替换旧连接。
- 想观察重连时，在比赛结束前将另一个按钮绑定到 Reconnect。它会先断开，随后由 Tick 驱动重连和状态恢复。
- 重新开局时，停止两个客户端和服务进程，再重启默认内存模式。使用文件模式时请为新局指定新目录，旧目录会恢复已有比赛。
