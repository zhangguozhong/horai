# Horai 接入

在 Unity 的 Package Manager 中选择 **Add package from git URL** 并输入以下地址。

```text
https://github.com/zhangguozhong/horai.git?path=/Packages/com.horai.tempo#main
```

客户端程序集引用 Horai。使用 .NET 服务端时，在安装 Horai NuGet 包的宿主项目中设置 `<HoraiIncludeServer>true</HoraiIncludeServer>` 并重新还原。

[启动本地服务并连接 Unity 客户端](https://github.com/zhangguozhong/horai#readme)
