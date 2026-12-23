package js.absolute.sync;

import android.content.Context;
import androidx.annotation.NonNull;
import androidx.work.Worker;
import androidx.work.WorkerParameters;

public final class AbsoluteBackgroundSyncWorker extends Worker {
    public AbsoluteBackgroundSyncWorker(@NonNull Context context, @NonNull WorkerParameters parameters) { super(context, parameters); }
    @NonNull @Override public Result doWork() {
        // Retire work persisted by older installations even before plugin load.
        androidx.work.WorkManager.getInstance(getApplicationContext()).cancelUniqueWork("absolutejs-background-sync");
        return Result.failure();
    }
}
