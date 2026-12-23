import BackgroundTasks
import Capacitor
import Foundation

private let taskSuffix = ".absolutejs.background-sync"

@objc(AbsoluteBackgroundSyncPlugin)
public class AbsoluteBackgroundSyncPlugin: CAPPlugin, CAPBridgedPlugin {
    public let identifier = "AbsoluteBackgroundSyncPlugin"
    public let jsName = "AbsoluteBackgroundSync"
    public let pluginMethods: [CAPPluginMethod] = [
        CAPPluginMethod(name: "configure", returnType: CAPPluginReturnPromise),
        CAPPluginMethod(name: "clear", returnType: CAPPluginReturnPromise),
        CAPPluginMethod(name: "runNow", returnType: CAPPluginReturnPromise),
        CAPPluginMethod(name: "status", returnType: CAPPluginReturnPromise),
    ]
    static var taskIdentifier: String { "\(Bundle.main.bundleIdentifier ?? "absolutejs.app")\(taskSuffix)" }
    static let defaults = UserDefaults.standard
    static let configKey = "absolutejs.background-sync.config"

    @objc public static func registerBackgroundTask() {
        BGTaskScheduler.shared.cancel(taskRequestWithIdentifier: taskIdentifier)
        defaults.removeObject(forKey: configKey)
    }
    public override func load() { Self.registerBackgroundTask() }
    @objc func clear(_ call: CAPPluginCall) { Self.registerBackgroundTask(); call.resolve() }
    @objc func configure(_ call: CAPPluginCall) { call.reject("A managed Sync session is required.") }
    @objc func runNow(_ call: CAPPluginCall) { call.reject("A managed Sync session is required.") }
    @objc func status(_ call: CAPPluginCall) { call.resolve(["configured": false, "running": false]) }
}
