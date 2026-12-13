import Foundation
import CoreBluetooth
import CryptoKit

// 每次应用会话使用新随机密钥，禁止把密钥直接当成可发现的服务 UUID。
// 线格式：小端 UInt32 序号 + 0..128 字节原文 + HMAC-SHA256 前 12 字节；空原文专供探活。
// HMAC 用于鉴别方向与完整性，不提供保密。上层仍须核验会话身份。
final class Wire {
    let service: CBUUID
    let host: Bool
    private let key: SymmetricKey
    private(set) var sent: UInt32 = 0
    private var top: UInt32 = 0
    private var history: UInt64 = 0
    init(_ secret: Data, host: Bool, domain: Data) {
        key = SymmetricKey(data: secret)
        self.host = host
        let uuid = HMAC<SHA256>.authenticationCode(for: domain, using: key)
        service = CBUUID(data: Data(uuid.prefix(16)))
    }
    private func tag(_ body: Data, fromHost: Bool) -> Data {
        var mac = HMAC<SHA256>(key: key)
        mac.update(data: Data([fromHost ? 1 : 0]))
        mac.update(data: body)
        return Data(mac.finalize().prefix(12))
    }
    func seal(_ payload: Data) -> Data? {
        guard sent < UInt32.max, payload.count <= 128 else {return nil}
        sent += 1
        var seq = sent.littleEndian
        var data = Data(bytes: &seq, count: 4)
        data.append(payload)
        data.append(tag(data, fromHost: host))
        return data
    }
    func open(_ data: Data) -> Data? {
        guard (16...144).contains(data.count) else {return nil}
        let body = data.dropLast(12)
        let expected = tag(body, fromHost: !host)
        var mismatch: UInt8 = 0
        for (a,b) in zip(expected, data.suffix(12)) { mismatch |= a ^ b }
        guard mismatch == 0 else {return nil}
        let id = data.withUnsafeBytes {UInt32(littleEndian: $0.loadUnaligned(as: UInt32.self))}
        guard id > 0 else {return nil}
        // 低功耗链路重连不重置窗口。迟到的不同命令由应用层决定是否接纳。
        if id > top {
            history = (history << (id-top)) | 1
            top = id
        } else {
            let age = top-id
            guard age < 64 else {return nil}
            let bit = UInt64(1) << age
            guard history & bit == 0 else {return nil}
            history |= bit
        }
        return Data(body.dropFirst(4))
    }
}

// Bluetooth 委托、发送和应用线程轮询共用一条串行队列，不依赖 Unity 主线程的 RunLoop。
private let queue = DispatchQueue(label: "Horai.BLE", qos: .userInitiated)
private var session: BleSession?
private let charID = CBUUID(string: "D0C10037-597B-408F-80DF-E787B417317A")
// 只传递当前设备的单调时钟差，跨端关联靠认证包序号。元数据不写入空口。
struct TimedInbox {
    private struct Entry {
        let payload: Data
        let id: UInt32
        let received, enqueued: UInt64
    }
    private var items: [Entry] = []
    private var dropped: Int64 = 0
    mutating func clear() { items.removeAll(keepingCapacity:true) }
    mutating func append(_ payload: Data, id: UInt32, received: UInt64, enqueued: UInt64) {
        if items.count >= 128 { items.removeFirst(); dropped += 1 }
        items.append(Entry(payload:payload,id:id,received:received,enqueued:enqueued))
    }
    mutating func read(_ out: UnsafeMutablePointer<UInt8>, _ capacity: Int, _ stamp: UInt64, _ meta: UnsafeMutablePointer<Int64>?) -> Int32 {
        guard let item=items.first, item.payload.count <= capacity else {return 0}
        if let m=meta {
            m[0]=Int64(item.id)
            m[1]=Int64((item.enqueued-item.received)/1000)
            m[2]=Int64((stamp-item.enqueued)/1000)
            m[3]=Int64(items.count)
            m[4]=dropped
        }
        items.removeFirst()
        item.payload.copyBytes(to:out,count:item.payload.count)
        return Int32(item.payload.count)
    }
}

private final class BleSession: NSObject, CBPeripheralManagerDelegate, CBCentralManagerDelegate, CBPeripheralDelegate {
    let wire: Wire
    var state: Int32 = 0
    var inbox = TimedInbox()
    var reject: Int64 = 0
    private var hostManager: CBPeripheralManager?
    private var centralManager: CBCentralManager?
    private var serverChar: CBMutableCharacteristic?
    private var peer: CBCentral?
    private var device: CBPeripheral?
    private var clientChar: CBCharacteristic?
    private var timer: DispatchSourceTimer?
    private var lastReceive: UInt64 = 0
    private var attempt: UInt64 = 0
    private var lastPing: UInt64 = 0
    private var running = false
    private var now: UInt64 {DispatchTime.now().uptimeNanoseconds}
    init(_ wire: Wire) { self.wire = wire }
    func start() {
        running = true
        if wire.host {
            hostManager = CBPeripheralManager(delegate: self, queue: queue)
        } else {
            centralManager = CBCentralManager(delegate: self, queue: queue)
        }
        let t = DispatchSource.makeTimerSource(queue: queue)
        t.schedule(deadline: .now() + .seconds(1), repeating: .seconds(1))
        t.setEventHandler { [weak self] in self?.watch() }
        timer = t
        t.resume()
    }
    func stop() {
        running = false
        timer?.cancel()
        timer = nil
        if let pm = hostManager {
            pm.delegate = nil
            if pm.state == .poweredOn {pm.stopAdvertising(); pm.removeAllServices()}
        }
        if let cm = centralManager {
            cm.delegate = nil
            if cm.state == .poweredOn {
                cm.stopScan()
                if let p = device {cm.cancelPeripheralConnection(p)}
            }
        }
        drop()
        hostManager = nil
        centralManager = nil
        serverChar = nil
    }
    private func drop() {
        state = 0
        peer = nil
        device?.delegate = nil
        device = nil
        clientChar = nil
        inbox.clear()
        lastReceive = 0
        lastPing = 0
    }
    private func managerChanged(_ status: CBManagerState) {
        drop()
        switch status {
        case .unauthorized: state = -2
        case .unsupported: state = -3
        case .poweredOff: state = -4
        default: break
        }
    }
    private func watch() {
        guard running else {return}
        if wire.host {
            if peer != nil && now-lastReceive > 7_000_000_000 {drop()}
            if state == -5, let pm = hostManager, pm.state == .poweredOn {
                pm.stopAdvertising();pm.removeAllServices();peripheralManagerDidUpdateState(pm)
            }
        } else if let p = device {
            let expired = lastReceive == 0 ? now-attempt > 18_000_000_000 : now-lastReceive > 7_000_000_000
            if expired {centralManager?.cancelPeripheralConnection(p);return}
            if clientChar?.isNotifying == true && now-lastPing > 1_500_000_000 {ping()}
        } else if let cm = centralManager, cm.state == .poweredOn && !cm.isScanning {scan(cm)}
    }
    private func ping() {
        if transmit(Data()) {lastPing = now}
    }
    // 队列满、MTU 不足时立即返回失败，不排队发送过期数据。
    func transmit(_ data: Data) -> Bool {
        reject=1
        guard running, data.isEmpty || state == 1, let frame = wire.seal(data) else {return false}
        if let pm = hostManager, let c = serverChar, let dest = peer,
           pm.state == .poweredOn {
            guard frame.count <= dest.maximumUpdateValueLength else {reject=2;return false}
            let ok=pm.updateValue(frame, for: c, onSubscribedCentrals: [dest])
            reject=ok ? 0 : 3
            return ok
        }
        if let p = device, p.state == .connected, let c = clientChar, c.isNotifying {
            guard p.canSendWriteWithoutResponse else {reject=4;return false}
            guard frame.count <= p.maximumWriteValueLength(for: .withoutResponse) else {reject=2;return false}
            reject=0
            p.writeValue(frame, for: c, type: .withoutResponse)
            return true
        }
        return false
    }
    private func accept(_ payload: Data, _ frame: Data, _ received: UInt64) {
        lastReceive = now
        state = 1
        if payload.isEmpty {
            if wire.host {ping()}
            return
        }
        let id=frame.withUnsafeBytes {UInt32(littleEndian:$0.loadUnaligned(as:UInt32.self))}
        inbox.append(payload,id:id,received:received,enqueued:now)
    }
    // 外设端只向通过校验的订阅方发通知，订阅本身不授予接收应用数据的资格。
    func peripheralManagerDidUpdateState(_ pm: CBPeripheralManager) {
        guard running, pm === hostManager else {return}
        managerChanged(pm.state)
        serverChar = nil
        guard pm.state == .poweredOn else {return}
        let c = CBMutableCharacteristic(type: charID, properties: [.writeWithoutResponse,.notify], value: nil, permissions: [.writeable])
        serverChar = c
        let s = CBMutableService(type: wire.service, primary: true)
        s.characteristics = [c]
        pm.add(s)
    }
    func peripheralManager(_ pm: CBPeripheralManager, didAdd service: CBService, error: Error?) {
        guard running, pm === hostManager, pm.state == .poweredOn, service.uuid == wire.service else {return}
        guard error == nil else {state = -5; return}
        pm.startAdvertising([CBAdvertisementDataServiceUUIDsKey:[wire.service]])
    }
    func peripheralManagerDidStartAdvertising(_ pm: CBPeripheralManager, error: Error?) {
        if running && pm === hostManager && error != nil {state = -5}
    }
    func peripheralManager(_ pm: CBPeripheralManager, central: CBCentral, didUnsubscribeFrom characteristic: CBCharacteristic) {
        if running && pm === hostManager && peer?.identifier == central.identifier && characteristic.uuid == charID {drop()}
    }
    func peripheralManager(_ pm: CBPeripheralManager, didReceiveWrite requests: [CBATTRequest]) {
        let received=now
        guard running, pm === hostManager, pm.state == .poweredOn else {return}
        for r in requests {
            guard r.characteristic.uuid == charID, r.offset == 0,
                  peer == nil || peer?.identifier == r.central.identifier,
                  let bytes = r.value, let data = wire.open(bytes) else {continue}
            peer = r.central
            accept(data,bytes,received)
        }
    }
    // 中心端发现动态服务，订阅后先发验证包。只有收到经过认证的帧才向上层报告就绪。
    func centralManagerDidUpdateState(_ cm: CBCentralManager) {
        guard running, cm === centralManager else {return}
        managerChanged(cm.state)
        if cm.state == .poweredOn {scan(cm)}
    }
    private func scan(_ cm: CBCentralManager) {
        guard running, device == nil, cm.state == .poweredOn else {return}
        cm.scanForPeripherals(withServices: [wire.service])
    }
    func centralManager(_ cm: CBCentralManager, didDiscover p: CBPeripheral, advertisementData: [String:Any], rssi RSSI: NSNumber) {
        guard running, cm === centralManager, device == nil else {return}
        cm.stopScan()
        device = p
        attempt = now
        p.delegate = self
        cm.connect(p)
    }
    func centralManager(_ cm: CBCentralManager, didConnect p: CBPeripheral) {
        if running && cm === centralManager && device === p {p.discoverServices([wire.service])}
    }
    func centralManager(_ cm: CBCentralManager, didFailToConnect p: CBPeripheral, error: Error?) {
        if running && cm === centralManager && device === p {drop();scan(cm)}
    }
    func centralManager(_ cm: CBCentralManager, didDisconnectPeripheral p: CBPeripheral, error: Error?) {
        if running && cm === centralManager && device === p {drop();scan(cm)}
    }
    func peripheral(_ p: CBPeripheral, didDiscoverServices error: Error?) {
        guard running, device === p else {return}
        guard error == nil, let s = p.services?.first(where: {$0.uuid == wire.service}) else {
            centralManager?.cancelPeripheralConnection(p);return
        }
        p.discoverCharacteristics([charID], for: s)
    }
    func peripheral(_ p: CBPeripheral, didDiscoverCharacteristicsFor service: CBService, error: Error?) {
        guard running, device === p, service.uuid == wire.service else {return}
        guard error == nil, let c = service.characteristics?.first(where: {$0.uuid == charID}) else {
            centralManager?.cancelPeripheralConnection(p);return
        }
        clientChar = c
        p.setNotifyValue(true, for: c)
    }
    func peripheral(_ p: CBPeripheral, didUpdateNotificationStateFor c: CBCharacteristic, error: Error?) {
        guard running, device === p, c === clientChar else {return}
        if error == nil && c.isNotifying {ping()} else {centralManager?.cancelPeripheralConnection(p)}
    }
    func peripheral(_ p: CBPeripheral, didUpdateValueFor c: CBCharacteristic, error: Error?) {
        let received=now
        guard running, device === p, c === clientChar, error == nil, let frame = c.value, let payload = wire.open(frame) else {return}
        accept(payload,frame,received)
    }
}

// 仅初始化权限请求，不广播、不扫描，不等待对手或定时探测。
private final class AccessRequest: NSObject, CBCentralManagerDelegate {
    static let shared = AccessRequest()
    var manager: CBCentralManager?
    func request() {
        if manager == nil {
            manager = CBCentralManager(delegate:self, queue:.main,
                options:[CBCentralManagerOptionShowPowerAlertKey:false])
        }
    }
    func centralManagerDidUpdateState(_ central: CBCentralManager) {
        if CBManager.authorization != .notDetermined { manager = nil }
    }
}


// 0 未决定，1 允许，-2 拒绝或受限。未知状态一律拒绝。
func access(_ status: CBManagerAuthorization) -> Int32 {
    switch status {
    case .allowedAlways: return 1
    case .notDetermined: return 0
    default: return -2
    }
}

@_cdecl("horai_ble_authorization")
public func horai_ble_authorization() -> Int32 { access(CBManager.authorization) }

@_cdecl("horai_ble_request_access")
public func horai_ble_request_access() -> Int32 {
    guard Thread.isMainThread else { return -1 }
    let status = horai_ble_authorization()
    if status == 0 { AccessRequest.shared.request() }
    return status
}

func mayStart(_ status: Int32, request: Int32) -> Bool {
    status == 1 || (status == 0 && request == 1)
}

@_cdecl("horai_ble_start")
public func horai_ble_start(_ host: Int32, _ secret: UnsafePointer<UInt8>?, _ keyLength: Int32,
                            _ domain: UnsafePointer<UInt8>?, _ length: Int32, _ request: Int32) -> Int32 {
    guard host == 0 || host == 1, let secret = secret, keyLength == 16,
          let domain = domain, (1...255).contains(length), request == 0 || request == 1 else { return -1 }
    let key = Data(bytes: secret, count: 16)
    guard key.contains(where: {$0 != 0}) else { return -1 }
    guard mayStart(horai_ble_authorization(), request: request) else { return -2 }
    let serviceDomain = Data(bytes: domain, count: Int(length))
    return queue.sync {
        guard session == nil else { return -6 }
        let link = BleSession(Wire(key, host: host == 1, domain: serviceDomain))
        session = link
        link.start()
        return 1
    }
}
@_cdecl("horai_ble_stop")
public func horai_ble_stop() { queue.sync {session?.stop(); session = nil} }
@_cdecl("horai_ble_state")
public func horai_ble_state() -> Int32 {queue.sync {session?.state ?? -1}}
@_cdecl("horai_ble_send")
public func horai_ble_send(_ ptr: UnsafePointer<UInt8>?, _ len: Int32) -> Int32 {
    horai_ble_send_timed(ptr,len,nil)
}
// 新入口需传入至少五个 Int64 的可写缓冲区，生命周期限本次同步调用。
@_cdecl("horai_ble_send_timed")
public func horai_ble_send_timed(_ ptr: UnsafePointer<UInt8>?, _ len: Int32, _ meta: UnsafeMutablePointer<Int64>?) -> Int32 {
    guard let ptr = ptr, (1...128).contains(len) else {return 0}
    let start=DispatchTime.now().uptimeNanoseconds
    return queue.sync {
        guard let link=session else {return 0}
        let entered=DispatchTime.now().uptimeNanoseconds
        let prior=link.wire.sent
        let ok=link.transmit(Data(bytes:ptr,count:Int(len)))
        if let m=meta {
            m[0]=link.wire.sent==prior ? 0 : Int64(link.wire.sent)
            m[1]=Int64((entered-start)/1000)
            m[2]=Int64((DispatchTime.now().uptimeNanoseconds-entered)/1000)
            m[3]=link.reject
            m[4]=0
        }
        return ok ? 1 : 0
    }
}
@_cdecl("horai_ble_poll")
public func horai_ble_poll(_ out: UnsafeMutablePointer<UInt8>?, _ capacity: Int32) -> Int32 {
    horai_ble_poll_timed(out,capacity,nil)
}
@_cdecl("horai_ble_poll_timed")
public func horai_ble_poll_timed(_ out: UnsafeMutablePointer<UInt8>?, _ capacity: Int32, _ meta: UnsafeMutablePointer<Int64>?) -> Int32 {
    guard let out = out, capacity > 0 else {return 0}
    return queue.sync {
        guard let link=session else {return 0}
        return link.inbox.read(out,Int(capacity),DispatchTime.now().uptimeNanoseconds,meta)
    }
}
