// 本地入口只负责启动和轮询。第一个参数指定回环端口，第二个参数为可选的存档目录。
int port = args.Length > 0 ? int.Parse(args[0]) : 17320;
using var host = new BattleServer(port, args.Length > 1 ? args[1] : null);
Console.WriteLine($"Listening on 127.0.0.1:{host.Port}");
// 循环频率决定检查网络的频率。每轮应推进几步由房间中的累计时间决定。
while (!host.Closed)
{
    host.Tick();
    Thread.Sleep(2);
}
