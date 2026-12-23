import Foundation
import JavaScriptCore
let js = JSContext()!
js.evaluateScript(nativeProtocol)
let fixture = try String(contentsOfFile: "native/fixture.js", encoding: .utf8)
let value = js.evaluateScript(fixture)
precondition(js.exception == nil && value?.toString() == "ok")
