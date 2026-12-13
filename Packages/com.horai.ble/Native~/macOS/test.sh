#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
xcrun swiftc -swift-version 5 -O HoraiBLE.swift Test.swift -o "$tmp/test"
"$tmp/test"
bash build.sh "$tmp/libHoraiBLE.dylib"
for cpu in arm64 x86_64; do xcrun lipo -archs "$tmp/libHoraiBLE.dylib" | grep -qw "$cpu"; done
python3 - "$tmp/libHoraiBLE.dylib" <<'PY'
import ctypes as C
import sys
lib=C.CDLL(sys.argv[1])
lib.horai_ble_stop.restype=None
assert lib.horai_ble_state()==-1
start=lib.horai_ble_start
start.argtypes=[C.c_int32,C.c_char_p,C.c_int32,C.c_char_p,C.c_int32,C.c_int32]
key=bytes(range(16))
for args in [(0,None,16,b'x',1,0),(2,key,16,b'x',1,0),(1,bytes(16),16,b'x',1,0),
             (1,key,15,b'x',1,0),(1,key,16,None,1,0),(1,key,16,b'x',0,0),
             (1,key,16,b'x',256,0),(1,key,16,b'x',1,2)]:
    assert start(*args)==-1
assert lib.horai_ble_authorization and lib.horai_ble_request_access
assert lib.horai_ble_send(b'abc',3)==0
assert lib.horai_ble_send(None,1)==0
assert lib.horai_ble_poll(C.create_string_buffer(128),128)==0
stamp=(C.c_int64*5)()
assert lib.horai_ble_poll_timed(C.create_string_buffer(128),128,stamp)==0
assert lib.horai_ble_send_timed(b'abc',3,stamp)==0
lib.horai_ble_stop()
lib.horai_ble_stop()
assert lib.horai_ble_state()==-1
print('HoraiBLE offline C ABI PASS')
PY
cp DriverTest.cs ../../Runtime/MacBleRadio.cs "$tmp/"
cat > "$tmp/Test.csproj" <<'EOFPROJECT'
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net8.0</TargetFramework>
    <OutputType>Exe</OutputType>
  </PropertyGroup>
</Project>
EOFPROJECT
dotnet run --project "$tmp/Test.csproj" -- "$tmp/libHoraiBLE.dylib"
