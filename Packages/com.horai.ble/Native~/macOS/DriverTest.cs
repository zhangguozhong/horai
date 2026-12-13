using System;
using System.Runtime.InteropServices;
using Horai.Ble;

static class DriverTest
{
    static void Check(bool value)
    {
        if (!value) throw new InvalidOperationException("Driver check failed.");
    }

    static void Main(string[] args)
    {
        Check(Marshal.SizeOf<BleStamp>() == 40);
        try { new MacBleRadio(args[0], new string('é', 128)); throw new InvalidOperationException(); }
        catch (ArgumentException) {}
        using var radio = new MacBleRadio(args[0], "sample.service.v1");
        Check(radio.State() == -1);
        Check(radio.Start(1, new byte[15]) == -1);
        Check(radio.Start(1, new byte[16]) == -1);
        Check(radio.Send(null, 1) == 0 && radio.Poll(new byte[1], 2) == 0);
        radio.Stop();
        Check(radio.State() == -1);
        Console.WriteLine("HoraiBLE managed driver PASS");
    }
}
