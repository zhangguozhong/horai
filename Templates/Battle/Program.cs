int port = args.Length > 0 ? int.Parse(args[0]) : 17320;
using var host = new BattleServer(port, args.Length > 1 ? args[1] : null);
Console.WriteLine($"Listening on 127.0.0.1:{host.Port}");
while (!host.Closed)
{
    host.Tick();
    Thread.Sleep(2);
}
