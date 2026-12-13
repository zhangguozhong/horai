# Horai BLE

独立的可选 macOS 13+ 数据报链路。Unity 程序集引用 `Horai.Ble`，或在 .NET 项目直接编译 `Runtime/MacBleRadio.cs`。包不依赖 Unity API，不随附二进制。请保留可独立运行的主链路。

## 构建和验证

在包根目录使用 Xcode 命令行工具构建。离线测试另需 Python 3 和 .NET 8 SDK，覆盖双架构、授权判断、协议、收件箱、C ABI 和托管加载，不初始化无线设备。

```sh
bash Native~/macOS/test.sh
bash Native~/macOS/build.sh "$TMPDIR/libHoraiBLE.dylib"
```

应用负责把产物嵌入 Contents/Frameworks，在最终签名时签署动态库，并在 Info.plist 提供 NSBluetoothAlwaysUsageDescription。沙盒应用另需蓝牙权限。仅在目标平台显式传入受信任的动态库绝对路径。库缺失、平台不支持或符号不匹配时构造会抛出异常，调用方应停用该链路。

## 会话

```csharp
using var radio = new Horai.Ble.MacBleRadio(libraryPath, "sample.service.v1");
if (radio.Authorization != Horai.Ble.BleAuthorization.Allowed) return;
if (radio.Start(isPeripheral ? 1 : 0, sharedKey) != 1) return;
// 会话持有者跨更新保留实例，在每次更新调用 State、Send 和 Poll，退出时 Dispose。
```

- 读取 Authorization 不会主动申请。由应用选择说明文字、询问时机和拒绝后的处理。主线程显式调用 RequestAccess 可启动系统授权，0 表示等待，1 已允许，-1 线程不符，-2 拒绝或受限。后续轮询 Authorization。Start 默认在未决定时返回 -2，应用显式传入 allowPermissionRequest 为 true 才可在未决定时启动并触发系统申请。拒绝或受限均返回 -2。
- 两端约定相同的服务域（1–255 个 UTF-8 字节）和每次新会话独立的非零 16 字节随机密钥。服务 UUID 为 HMAC-SHA256(key, domain) 的前 16 字节。域只影响发现。应用须通过可信信道交换密钥并校验业务身份与时效。包认证方向、序号和明文，提供 64 包重放窗口，不加密。
- 单线程驱动，每进程一个活动会话。Start 返回 1 表示异步启动，-1 参数非法，-6 已占用。State 返回 1 表示已收到认证帧，0 正在连接，-1 未启动，-2 未授权，-3 不支持，-4 蓝牙关闭，-5 服务初始化失败。Stop 可重复调用。
- Send 接受 1–128 字节，返回 1 仅表示系统接收，MTU 不足或背压时返回 0。空中帧另有 16 字节开销。Poll 推荐 128 字节缓冲区，返回载荷长度，0 表示无包或空间不足，空间不足保留队首。队列上限 128，满时淘汰最旧包。
- 每次调用后立即读取 Meta。Wire 为原生序号，Stage1 和 Stage2 单位微秒。发送时分别表示排队和执行时间，Detail 为 0 成功、1 未就绪、2 超 MTU、3 通知失败、4 无写入机会。接收时分别为回调至入队、入队至出队时间，Detail 为出队前深度，Overflows 为会话累计淘汰数。

离线验证不覆盖系统弹窗、真机协商、实际吞吐或重连。发布前应在两台设备上验证应用的授权与回退策略、最大包收发和断连恢复。
