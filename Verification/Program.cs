using System;
using Horai;

static partial class Verify
{
    static void Check(bool condition, [System.Runtime.CompilerServices.CallerLineNumber] int line=0,
        [System.Runtime.CompilerServices.CallerFilePath] string path="")
    {
        if (!condition) throw new Exception(System.IO.Path.GetFileName(path)+" line "+line);
    }

    static void Main()
    {
        TestMultiPath();
        TestInputDelivery();
        TestPlaybackClock();
        TestNetworkTrace();
        TestReplayLink();
        TestRecovery();
        Console.WriteLine("Horai regression passed");
    }
}
