using System;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;

namespace Horai.Ble
{
    public enum BleAuthorization { DeniedOrRestricted = -2, Unknown = 0, Allowed = 1 }

    [StructLayout(LayoutKind.Sequential)]
    public struct BleStamp
    {
        public long Wire, Stage1, Stage2, Detail, Overflows;
    }

    /// <summary>macOS 13+. Drive from one thread. One active session per process.</summary>
    public sealed class MacBleRadio : IDisposable
    {
        public const int PayloadLimit = 128;
        [DllImport("/usr/lib/libSystem.B.dylib")]
        static extern IntPtr dlopen(string path, int mode);
        [DllImport("/usr/lib/libSystem.B.dylib")]
        static extern IntPtr dlsym(IntPtr handle, string name);

        [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
        delegate int StartFn(int host, [In] byte[] key, int keyLength, [In] byte[] domain, int length, int request);
        [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
        delegate int PacketFn([In, Out] byte[] data, int count, out BleStamp stamp);
        [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
        delegate int StatusFn();
        [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
        delegate void StopFn();

        static readonly object Gate = new object();
        static IntPtr handle;
        static string loadedPath;
        readonly StartFn start;
        readonly PacketFn send, poll;
        readonly StatusFn state, authorization, requestAccess;
        readonly StopFn stop;
        readonly byte[] domain;
        bool active;
        public BleStamp Meta { get; private set; }

        static T Function<T>(IntPtr library, string name) where T : Delegate
        {
            var pointer = dlsym(library, "horai_ble_" + name);
            if (pointer == IntPtr.Zero) throw new EntryPointNotFoundException(name);
            return Marshal.GetDelegateForFunctionPointer<T>(pointer);
        }

        public MacBleRadio(string library, string serviceDomain)
        {
            if (string.IsNullOrEmpty(serviceDomain) || Encoding.UTF8.GetByteCount(serviceDomain) > 255)
                throw new ArgumentException("Expected 1..255 UTF-8 bytes.", nameof(serviceDomain));
            domain = Encoding.UTF8.GetBytes(serviceDomain);
            if (string.IsNullOrEmpty(library) || library[0] != '/' || library.IndexOf('\0') >= 0)
                throw new ArgumentException("Expected an absolute macOS library path.", nameof(library));
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.OSX)) throw new PlatformNotSupportedException();
            library = Path.GetFullPath(library);
            lock (Gate)
            {
                // Swift callbacks may complete after Stop. Keep one library loaded for the process.
                if (handle != IntPtr.Zero && loadedPath != library)
                    throw new InvalidOperationException("Another BLE library is already loaded.");
                var h = handle == IntPtr.Zero ? dlopen(library, 2) : handle;
                if (h == IntPtr.Zero) throw new DllNotFoundException(library);
                start = Function<StartFn>(h, "start");
                state = Function<StatusFn>(h, "state");
                send = Function<PacketFn>(h, "send_timed");
                poll = Function<PacketFn>(h, "poll_timed");
                stop = Function<StopFn>(h, "stop");
                authorization = Function<StatusFn>(h, "authorization");
                requestAccess = Function<StatusFn>(h, "request_access");
                handle = h;
                loadedPath = library;
            }
        }

        public BleAuthorization Authorization => (BleAuthorization)authorization();
        /// <summary>Main thread only. 0 pending, 1 allowed, -1 wrong thread, -2 denied or restricted.</summary>
        public int RequestAccess() => requestAccess();

        public int Start(int host, byte[] key, bool allowPermissionRequest = false)
        {
            if (active) return -6;
            if ((host != 0 && host != 1) || key == null || key.Length != 16) return -1;
            int result = start(host, key, key.Length, domain, domain.Length, allowPermissionRequest ? 1 : 0);
            active = result == 1;
            return result;
        }

        public int State() => active ? state() : -1;
        public int Send(byte[] data, int count) => Transfer(send, data, count, PayloadLimit);
        public int Poll(byte[] data, int capacity) => Transfer(poll, data, capacity, int.MaxValue);

        int Transfer(PacketFn operation, byte[] data, int count, int limit)
        {
            Meta = default;
            if (!active || data == null || count <= 0 || count > limit || count > data.Length) return 0;
            int result = operation(data, count, out var stamp);
            if (result > 0 || operation == send) Meta = stamp;
            return result;
        }

        public void Stop()
        {
            if (active) stop();
            active = false;
            Meta = default;
        }

        public void Dispose() => Stop();
    }
}
