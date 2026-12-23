import AbsoluteDevicesCapacitor
import CryptoKit
import Foundation
import SQLite3

private let SQLITE_TRANSIENT = unsafeBitCast(-1, to: sqlite3_destructor_type.self)

private final class NoRedirect: NSObject, URLSessionTaskDelegate {
    func urlSession(_ session: URLSession, task: URLSessionTask, willPerformHTTPRedirection response: HTTPURLResponse, newRequest request: URLRequest, completionHandler: @escaping (URLRequest?) -> Void) { completionHandler(nil) }
}
import JavaScriptCore
import BackgroundTasks

private enum SyncNativeError: Error { case invalidResponse(String) }
public enum ManagedSyncWorker {
    private static let config = "absolutejs.sync.worker.v2"
    private static let dataKeyName = "absolutejs.sync.data-key.v1"
    private static let identifier = (Bundle.main.bundleIdentifier ?? "absolutejs.app") + ".absolutejs.managed-sync"
    private static func check(_ ok: Bool) throws {
        if !ok { throw SyncNativeError.invalidResponse("Sync denied") }
    }
    private static func schedule() throws {
        let request = BGProcessingTaskRequest(identifier: identifier)
        request.requiresNetworkConnectivity = true
        request.earliestBeginDate = Date(timeIntervalSinceNow: 900)
        try BGTaskScheduler.shared.submit(request)
    }
    public static func register() -> Bool {
        BGTaskScheduler.shared.register(forTaskWithIdentifier: identifier, using: nil) { task in
            let work = Task {
                do {
                    if let raw = try AbsoluteSecureStorageVault.get(config) {
                        let cfg = try object(raw)
                        if (cfg["until"] as? Double ?? 0) > now() {
                            try? schedule()
                            try await run(raw,cfg)
                        }
                    }
                    task.setTaskCompleted(success:true)
                } catch { task.setTaskCompleted(success:false) }
            }
            task.expirationHandler = { work.cancel() }
        }
    }
    private static func now() -> Double { Date().timeIntervalSince1970 * 1000 }
    private static func json(_ value: Any) throws -> String {
        String(decoding:try JSONSerialization.data(withJSONObject:value),as:UTF8.self)
    }
    public static func install(origin:String, namespace:String, key:String, until:Double, retry:Bool, credential:String) throws {
        try check(origin.range(of:"^https://[a-z0-9.-]+$",options:.regularExpression) != nil && !namespace.isEmpty && !namespace.contains("\0") && until > now() && until <= now()+86400000)
        try check(credential.range(of:"^[a-zA-Z0-9._~-]{24,2048}$",options:.regularExpression) != nil)
        let parts = try JSONSerialization.jsonObject(with:Data(key.utf8)) as? [String]
        try check(parts?.count == 5)
        let raw = try json(["origin":origin,"ns":namespace,"key":key,"until":until,"retry":retry,"credential":credential,"generation":UUID().uuidString] as [String:Any])
        try AbsoluteSecureStorageVault.set(config,value:raw)
        try schedule()
    }
    public static func clear() throws {
        try AbsoluteSecureStorageVault.remove(config)
        BGTaskScheduler.shared.cancel(taskRequestWithIdentifier:identifier)
    }
    private static func run(_ raw:String,_ cfg:[String:Any]) async throws {
        guard let origin=cfg["origin"] as? String,let credential=cfg["credential"] as? String else {throw SyncNativeError.invalidResponse("Configuration")}
        let id=UUID().uuidString
        let documents=try FileManager.default.url(for:.documentDirectory,in:.userDomainMask,appropriateFor:nil,create:false)
        var handle: OpaquePointer?
        defer { sqlite3_close(handle) }
        guard sqlite3_open_v2(documents.appendingPathComponent("absolutejs-sync-local-v1SQLite.db").path,&handle,SQLITE_OPEN_READWRITE | SQLITE_OPEN_FULLMUTEX,nil)==SQLITE_OK,let db=handle else {throw SyncNativeError.invalidResponse("SQLite")}
        sqlite3_busy_timeout(db,3000)
        let pending=try step(db,raw,cfg,id,nil,nil)
        guard let body=pending["body"] as? String else {return}
        let response=try await post(origin+"/sync/native/lease",body,credential)
        let lease=try object(response)
        guard let token=lease["token"] as? String, let expiry=lease["expiresAt"] as? Double else {throw SyncNativeError.invalidResponse("Lease")}
        _ = try step(db,raw,cfg,id,pending,nil)
        try check(expiry > now())
        let reply=try await post(origin+"/sync/native/send",body,token)
        _ = try step(db,raw,cfg,id,pending,reply)
    }
    static func evaluate(_ input:String) throws -> String {
        guard let js=JSContext() else {throw SyncNativeError.invalidResponse("Runtime")}
        js.evaluateScript(nativeProtocol)
        guard let value=js.objectForKeyedSubscript("transition")?.call(withArguments:[input]),js.exception == nil,value.isString,let output=value.toString() else {throw SyncNativeError.invalidResponse("Transaction")}
        return output
    }
    private static func step(_ db:OpaquePointer,_ raw:String,_ cfg:[String:Any],_ id:String,_ pending:[String:Any]?,_ reply:String?) throws -> [String:Any] {
        try Task.checkCancellation()
        guard let ns=cfg["ns"] as? String,let until=cfg["until"] as? Double,try AbsoluteSecureStorageVault.get(config)==raw else {throw SyncNativeError.invalidResponse("Session")}
        try execute(db,"BEGIN IMMEDIATE")
        do {
            var x:[String:Any]=["id":id,"until":until]
            x["key"]=cfg["key"];x["retry"]=cfg["retry"]
            x["marker"]=try rows(db,"SELECT installation_id FROM absolute_sync_metadata WHERE namespace=?",[ns]).first?.first
            x["body"]=pending?["body"];x["baseText"]=pending?["baseText"];x["response"]=reply
            var size=0
            for kind in ["mutation","collection"] {
                let m=kind=="mutation"
                let column=m ? "operation_id":"collection_key"
                let order=m ? "created_at,operation_id":"collection_key"
                let all=try rows(db,"SELECT \(column),record_json FROM absolute_sync_\(kind)s WHERE namespace=? ORDER BY \(order) LIMIT 513",[ns])
                try check(all.count<=512)
                x[m ? "m":"c"]=try all.map { pair in
                    size += pair[1].utf8.count
                    try check(size<=4194304)
                    return [pair[0],try decodeRecord(pair[1],kind:kind,namespace:ns)]
                }
            }
            x["now"]=now()
            let result=try object(evaluate(json(x)))
            guard let changes=result["changes"] as? [[String]] else {throw SyncNativeError.invalidResponse("Changes")}
            for c in changes {
                let column=c[0]=="mutation" ? "operation_id":"collection_key"
                let clause=" WHERE namespace=? AND \(column)=?"
                if c[2].isEmpty { try execute(db,"DELETE FROM absolute_sync_mutations"+clause,[ns,c[1]]) }
                else {
                    let encrypted=try encodeRecord(c[2],kind:c[0],namespace:ns,name:c[3])
                    try execute(db,"UPDATE absolute_sync_\(c[0])s SET record_json=?"+clause,[encrypted,ns,c[1]])
                }
            }
            try Task.checkCancellation()
            try check(try AbsoluteSecureStorageVault.get(config)==raw && until>now())
            try execute(db,"COMMIT")
            return result
        } catch {try? execute(db,"ROLLBACK"); throw error}
    }
    private static func post(_ address:String,_ body:String,_ token:String) async throws -> String {
        try Task.checkCancellation()
        guard let url=URL(string:address),url.scheme=="https",body.utf8.count<=1048576,token.range(of:"^[a-zA-Z0-9._~-]{24,2048}$",options:.regularExpression) != nil else {throw SyncNativeError.invalidResponse("Endpoint")}
        var request=URLRequest(url:url)
        request.httpMethod="POST";request.httpBody=Data(body.utf8);request.timeoutInterval=15
        request.setValue("Bearer "+token,forHTTPHeaderField:"Authorization")
        request.setValue("application/json",forHTTPHeaderField:"Content-Type")
        let session=URLSession(configuration:.ephemeral,delegate:NoRedirect(),delegateQueue:nil)
        defer {session.invalidateAndCancel()}
        let (bytes,response)=try await session.bytes(for:request)
        try check((response as? HTTPURLResponse)?.statusCode==200)
        var data=Data()
        for try await byte in bytes { try check(data.count<1048576);data.append(byte) }
        guard let text=String(data:data,encoding:.utf8) else {throw SyncNativeError.invalidResponse("Response")}
        return text
    }
    private static func decodeRecord(_ raw:String,kind:String,namespace:String)throws -> String {
        guard let e=try object(raw)["__absoluteSyncProtected"] as? [String:String],e["protector"]=="aes-256-gcm-v1",let name=e["name"],let value=e["value"],let bytes=Data(base64Encoded:value),let key=try dataKey() else {throw SyncNativeError.invalidResponse("Protection")}
        let data=try AES.GCM.open(AES.GCM.SealedBox(combined:bytes),using:key,authenticating:aad(kind,namespace,name))
        return String(decoding:data,as:UTF8.self)
    }
    private static func encodeRecord(_ raw:String,kind:String,namespace:String,name:String)throws -> String {
        guard let key=try dataKey(),let bytes=try AES.GCM.seal(Data(raw.utf8),using:key,authenticating:aad(kind,namespace,name)).combined else {throw SyncNativeError.invalidResponse("Protection")}
        return try json(["__absoluteSyncProtected":["name":name,"protector":"aes-256-gcm-v1","value":bytes.base64EncodedString()]])
    }

    private static func object(_ json: String) throws -> [String: Any] { guard let value = try JSONSerialization.jsonObject(with: Data(json.utf8)) as? [String: Any] else { throw SyncNativeError.invalidResponse("Invalid local Sync record.") }; return value }
    private static func dataKey() throws -> SymmetricKey? { guard let value = try AbsoluteSecureStorageVault.get(dataKeyName) else { return nil }; guard let bytes = Data(base64Encoded: value), bytes.count == 32 else { throw SyncNativeError.invalidResponse("Protected Sync data key is invalid.") }; return SymmetricKey(data: bytes) }
    private static func aad(_ kind: String, _ namespace: String, _ name: String) -> Data { Data("absolute-sync-v1\u{0}\(kind)\u{0}\(namespace)\u{0}\(name)".utf8) }
    private static func rows(_ db: OpaquePointer, _ sql: String, _ bindings: [String]) throws -> [[String]] { var statement: OpaquePointer?; guard sqlite3_prepare_v2(db,sql,-1,&statement,nil)==SQLITE_OK else { throw SyncNativeError.invalidResponse("SQLite prepare failed.") }; defer{sqlite3_finalize(statement)}; for (i,value) in bindings.enumerated(){sqlite3_bind_text(statement,Int32(i+1),(value as NSString).utf8String,-1,SQLITE_TRANSIENT)}; var output:[[String]]=[]; var status=sqlite3_step(statement);var total=0;while status==SQLITE_ROW { for index in 0..<sqlite3_column_count(statement) { total += Int(sqlite3_column_bytes(statement,index));try check(total<=4194304) }; output.append((0..<sqlite3_column_count(statement)).map{String(cString:sqlite3_column_text(statement,$0))}); status=sqlite3_step(statement) };try check(status==SQLITE_DONE); return output }
    private static func execute(_ db: OpaquePointer, _ sql: String, _ bindings: [String] = []) throws { var statement: OpaquePointer?; guard sqlite3_prepare_v2(db,sql,-1,&statement,nil)==SQLITE_OK else { throw SyncNativeError.invalidResponse("SQLite prepare failed.") }; defer{sqlite3_finalize(statement)}; for(i,value)in bindings.enumerated(){sqlite3_bind_text(statement,Int32(i+1),(value as NSString).utf8String,-1,SQLITE_TRANSIENT)}; guard sqlite3_step(statement)==SQLITE_DONE else { throw SyncNativeError.invalidResponse("SQLite write failed.") } }
}
