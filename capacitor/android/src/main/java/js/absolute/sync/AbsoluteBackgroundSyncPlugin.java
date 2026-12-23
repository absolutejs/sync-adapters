package js.absolute.sync;

import androidx.work.WorkManager;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.CapacitorPlugin;

@CapacitorPlugin(name = "AbsoluteBackgroundSync")
public class AbsoluteBackgroundSyncPlugin extends Plugin {
    private void retire() {
        WorkManager.getInstance(getContext()).cancelUniqueWork("absolutejs-background-sync");
        getContext().getSharedPreferences("absolutejs-background-sync", 0).edit().clear().apply();
    }
    @Override public void load() { retire(); }
    @PluginMethod public void clear(PluginCall call) { retire(); call.resolve(); }
    @PluginMethod public void configure(PluginCall call) { call.reject("A managed Sync session is required."); }
    @PluginMethod public void runNow(PluginCall call) { call.reject("A managed Sync session is required."); }
    @PluginMethod public void status(PluginCall call) {
        com.getcapacitor.JSObject result = new com.getcapacitor.JSObject();
        result.put("configured", false);
        result.put("running", false);
        call.resolve(result);
    }
}
