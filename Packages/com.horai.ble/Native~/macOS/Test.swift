import Foundation
import CoreBluetooth

// 不构造 CBCentralManager / CBPeripheralManager。本地可验证线格式和重放约束，无需蓝牙授权或真机。
@main enum VerifyHoraiBLE {
    static func main() {
        // 入队时间由测试注入，无需睡眠、蓝牙硬件或跨机时钟校准。
        for request: Int32 in [0,1] {
            precondition(!mayStart(access(.denied), request: request))
            precondition(!mayStart(access(.restricted), request: request))
            precondition(mayStart(access(.allowedAlways), request: request))
            precondition(mayStart(access(.notDetermined), request: request) == (request == 1))
        }
        print("BLE authorization boundaries PASS")
        var inbox=TimedInbox()
        for id in 1...129 {
            inbox.append(Data([UInt8(id),2]), id:UInt32(id), received:1_000, enqueued:5_850)
        }
        var meta=[Int64](repeating:0,count:5)
        var bytes=[UInt8](repeating:0,count:2)
        precondition(inbox.read(&bytes,1,21_500,&meta)==0)
        precondition(inbox.read(&bytes,2,21_500,&meta)==2)
        precondition(meta == [2,4,15,128,1] && bytes == [2,2])
        precondition(inbox.read(&bytes,2,22_500,nil)==2 && bytes == [3,2])
        inbox.clear()
        precondition(inbox.read(&bytes,2,23_500,&meta)==0)
        inbox.append(Data([4]),id:70000,received:1_000,enqueued:2_000)
        precondition(inbox.read(&bytes,2,22_500,&meta)==1)
        precondition(meta == [70000,1,20,1,1])
        print("HoraiBLE timed inbox PASS: callback, wait, depth, overflow, sequence, clear")
        let secret = Data((0..<16).map(UInt8.init))
        let domain = Data("sample.service.v1".utf8)
        let host = Wire(secret, host: true, domain: domain)
        let guest = Wire(secret, host: false, domain: domain)
        let oldHost = Wire(Data(repeating: 1, count: 16), host: true, domain: domain)
        precondition(host.service == guest.service && host.service != oldHost.service)
        precondition(host.service.data != secret)
        precondition(host.service != Wire(secret, host: true, domain: Data([1])).service)
        for n in [0,1,26,52,126,128] {
            let payload = Data((0..<n).map(UInt8.init))
            let request = guest.seal(payload)!
            precondition(request.count == n + 16)
            for pos in 0..<request.count {
                var corrupt = request
                corrupt[pos] ^= 1
                precondition(host.open(corrupt) == nil)
            }
            precondition(guest.open(request) == nil)
            precondition(oldHost.open(request) == nil)
            precondition(host.open(request) == payload)
            precondition(host.open(request) == nil)
            let reply = host.seal(payload)!
            precondition(guest.open(reply) == payload)
            precondition(guest.open(reply) == nil)
        }
        precondition(host.seal(Data(repeating: 0, count: 129)) == nil)
        precondition(host.open(Data(repeating: 0, count: 15)) == nil)
        precondition(host.open(Data(repeating: 0, count: 145)) == nil)
        let reordered = (0...64).map { host.seal(Data([UInt8($0)]))! }
        precondition(guest.open(reordered[64]) == Data([64]))
        precondition(guest.open(reordered[0]) == nil)
        precondition(guest.open(reordered[1]) == Data([1]))
        precondition(guest.open(reordered[1]) == nil)
        let a=host.seal(Data([7]))!
        precondition(guest.open(a) == Data([7]))
        precondition(guest.open(reordered[1]) == nil)
        print("HoraiBLE wire PASS: bind, 0/1/26/52/126/128B, corruption, wrong key/direction, duplicate, out-of-order, late")
    }
}
