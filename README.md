# Horai 接入指南

Horai 提供 Unity 客户端和 .NET 服务端的固定步帧同步。以下步骤用一台电脑启动一个本地服务，连接两个 Unity 客户端。

## 1. 在 Unity 中安装

使用 Unity 2022.3，确保本机已安装 Git。打开 **Window → Package Manager → + → Add package from git URL**，粘贴核心包地址。

```text
https://github.com/zhangguozhong/horai.git?path=/Packages/com.horai.tempo#main
```

如果项目使用 asmdef，添加对 `Horai` 的引用。客户端不要定义 `BATTLESYNC_INCLUDE_SERVER`。需要 KCP 时，再以同样方式安装可选的传输包。下面的 TCP 模板只需核心包。

```text
https://github.com/zhangguozhong/horai.git?path=/Packages/com.horai.kcp#main
```

## 2. 启动本地 .NET 服务

安装 .NET 8 SDK，在终端执行以下命令。首次运行会从仓库源码生成本地 NuGet 包。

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

## 3. 连接两个 Unity 客户端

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

## 4. 接入自己的项目

- **共用规则**　修改 `Shared/GameRule.cs` 的命令、Step、Save 和 Load。确保客户端和服务端使用同一份规则、配置和快照格式。发布时把 Unity Git URL 中的 main 换成与服务端构建一致的提交号。
- **游戏网络**　实现 `IBattleLink`，向 Player 传入连接工厂，并在服务端替换 TcpLink。保留消息边界及可靠、实时通道语义。正式环境使用异步收发并在驱动线程处理消息。
- **业务服务**　在 `Server/Business.cs` 对接身份、存储和结算，在 `Server/BattleServer.cs` 绑定实际实现。模板使用公开的本机开发凭据和单机存储，只能本地运行。部署前接入可信鉴权、受保护传输及幂等账本。

已有 .NET 项目可将上面生成的 feed 作为本地 NuGet 源，安装 `Horai`。需要房间服务端类型时，在宿主项目中启用以下属性，然后重新还原依赖。

```xml
<PropertyGroup>
  <HoraiIncludeServer>true</HoraiIncludeServer>
</PropertyGroup>
```
