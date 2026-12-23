package js.absolute.sync;

import android.content.Context;
import android.database.Cursor;
import android.database.sqlite.SQLiteDatabase;
import androidx.work.*;
import java.util.concurrent.TimeUnit;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.io.*;
import java.util.*;
import javax.net.ssl.HttpsURLConnection;
import java.security.SecureRandom;
import javax.crypto.Cipher;
import javax.crypto.spec.*;
import android.util.Base64;
import js.absolute.devices.AbsoluteSecureStorageVault;
import org.json.*;

public final class ManagedSyncWorker extends Worker {
    private static final String CONFIG="absolutejs.sync.worker.v2", DATA_KEY="absolutejs.sync.data-key.v1";
    private static final int MAX=1024*1024;
    public ManagedSyncWorker(Context context,WorkerParameters params){super(context,params);}
    private static void check(boolean ok){if(!ok)throw new IllegalStateException("Sync denied");}

    public static void install(Context c,String origin,String namespace,String key,long until,boolean retry,String credential)throws Exception {
        URI uri=new URI(origin);
        check("https".equals(uri.getScheme())&&uri.getHost()!=null&&origin.equals("https://"+uri.getHost())&&credential.matches("[a-zA-Z0-9._~-]{24,2048}"));
        check(!namespace.isEmpty()&&!namespace.contains("\0")&&new JSONArray(key).length()==5&&until>System.currentTimeMillis()&&until<=System.currentTimeMillis()+86400000);
        AbsoluteSecureStorageVault.set(c,CONFIG,new JSONObject().put("origin",origin).put("ns",namespace).put("key",key).put("until",until).put("retry",retry).put("credential",credential).put("generation",UUID.randomUUID().toString()).toString());
        Constraints constraints=new Constraints.Builder().setRequiredNetworkType(NetworkType.CONNECTED).build();
        WorkManager.getInstance(c).enqueueUniquePeriodicWork(CONFIG,ExistingPeriodicWorkPolicy.CANCEL_AND_REENQUEUE,new PeriodicWorkRequest.Builder(ManagedSyncWorker.class,15,TimeUnit.MINUTES).setConstraints(constraints).build());
    }
    public static void clear(Context c)throws Exception {
        AbsoluteSecureStorageVault.remove(c,CONFIG);
        WorkManager.getInstance(c).cancelUniqueWork(CONFIG);
    }
    private Context ctx(){return getApplicationContext();}
    public Result doWork(){
        try{
            String raw=AbsoluteSecureStorageVault.get(ctx(),CONFIG);
            if(raw==null)return Result.success();
            JSONObject cfg=new JSONObject(raw);
            try(SQLiteDatabase db=SQLiteDatabase.openDatabase(ctx().getDatabasePath("absolutejs-sync-local-v1SQLite.db").getPath(),null,SQLiteDatabase.OPEN_READWRITE)){
                String id=UUID.randomUUID().toString();
                JSONObject pending=step(db,cfg,raw,id,null,null);
                if(!pending.has("body"))return Result.success();
                String body=pending.getString("body");
                String origin=cfg.getString("origin");
                JSONObject lease=new JSONObject(post(origin+"/sync/native/lease",body,cfg.getString("credential")));
                String token=lease.getString("token");
                check(token.matches("[a-zA-Z0-9._~-]{24,2048}"));
                step(db,cfg,raw,id,pending,null);
                check(!isStopped()&&lease.getLong("expiresAt")>System.currentTimeMillis());
                String reply=post(origin+"/sync/native/send",body,token);
                step(db,cfg,raw,id,pending,reply);
            }
            return Result.success();
        }catch(Exception e){return Result.failure();}
    }
    private JSONObject step(SQLiteDatabase db,JSONObject cfg,String raw,String id,JSONObject pending,String reply)throws Exception{
        String ns=cfg.getString("ns");
        db.beginTransaction();
        try{
            check(!isStopped()&&raw.equals(AbsoluteSecureStorageVault.get(ctx(),CONFIG)));
            JSONObject x=new JSONObject().put("key",cfg.getString("key")).put("until",cfg.getLong("until")).put("retry",cfg.getBoolean("retry")).put("id",id);
            try(Cursor c=db.rawQuery("SELECT installation_id FROM absolute_sync_metadata WHERE namespace=?",new String[]{ns})){
                check(c.moveToFirst());x.put("marker",c.getString(0));
            }
            if(pending!=null)x.put("body",pending.getString("body")).put("baseText",pending.getString("baseText"));
            if(reply!=null)x.put("response",reply);
            int bytes=0;
            for(String kind:new String[]{"mutation","collection"}){
                boolean m=kind.equals("mutation");
                JSONArray rows=new JSONArray();
                try(Cursor c=db.rawQuery("SELECT "+(m?"operation_id":"collection_key")+",record_json FROM absolute_sync_"+kind+"s WHERE namespace=? ORDER BY "+(m?"created_at,operation_id":"collection_key")+" LIMIT 513",new String[]{ns})){
                    while(c.moveToNext()){
                        bytes+=c.getString(1).length();
                        check(bytes<=4*MAX && rows.length()<512);
                        rows.put(new JSONArray().put(c.getString(0)).put(decodeRecord(ctx(),c.getString(1),kind,ns)));
                    }
                }
                x.put(m?"m":"c",rows);
            }
            JSONObject output=new JSONObject(evaluate(x.put("now",System.currentTimeMillis()).toString()));
            JSONArray changes=output.getJSONArray("changes");
            for(int i=0;i<changes.length();i++){
                JSONArray change=changes.getJSONArray(i);
                String kind=change.getString(0),row=change.getString(1),value=change.getString(2);
                String clause=" WHERE namespace=? AND "+(kind.equals("mutation")?"operation_id":"collection_key")+"=?";
                if(value.isEmpty()) db.execSQL("DELETE FROM absolute_sync_mutations"+clause,new Object[]{ns,row});
                else db.execSQL("UPDATE absolute_sync_"+kind+"s SET record_json=?"+clause,new Object[]{encodeRecord(ctx(),value,kind,ns,change.getString(3)),ns,row});
            }
            check(!isStopped()&&cfg.getLong("until")>System.currentTimeMillis()&&raw.equals(AbsoluteSecureStorageVault.get(ctx(),CONFIG)));
            db.setTransactionSuccessful();
            return output;
        }finally{db.endTransaction();}
    }
    static String evaluate(String input){
        org.mozilla.javascript.Context js=org.mozilla.javascript.Context.enter();
        try{
            js.setOptimizationLevel(-1);
            js.setLanguageVersion(org.mozilla.javascript.Context.VERSION_ES6);
            org.mozilla.javascript.Scriptable scope=js.initSafeStandardObjects();
            js.evaluateString(scope,NativeProtocol.SOURCE,"sync",1,null);
            org.mozilla.javascript.Function fn=(org.mozilla.javascript.Function)scope.get("transition",scope);
            return org.mozilla.javascript.Context.toString(fn.call(js,scope,scope,new Object[]{input}));
        }finally{org.mozilla.javascript.Context.exit();}
    }
    private String post(String url,String body,String token)throws Exception{
        byte[] data=body.getBytes(StandardCharsets.UTF_8);
        check(!isStopped()&&data.length<=MAX);
        HttpsURLConnection c=(HttpsURLConnection)new URL(url).openConnection();
        try{
            c.setConnectTimeout(6000);c.setReadTimeout(10000);c.setInstanceFollowRedirects(false);
            c.setRequestMethod("POST");c.setDoOutput(true);c.setFixedLengthStreamingMode(data.length);
            c.setRequestProperty("Authorization","Bearer "+token);c.setRequestProperty("Content-Type","application/json");
            try(OutputStream out=c.getOutputStream()){out.write(data);}
            check(c.getResponseCode()==200);
            try(InputStream in=c.getInputStream();ByteArrayOutputStream out=new ByteArrayOutputStream()){
                byte[] buf=new byte[8192];int n;
                while((n=in.read(buf))!=-1){check(!isStopped()&&out.size()+n<=MAX);out.write(buf,0,n);}
                return out.toString("UTF-8");
            }
        }finally{c.disconnect();}
    }

    private static byte[] dataKey(Context context)throws Exception{String value=AbsoluteSecureStorageVault.get(context,DATA_KEY);if(value==null)return null;byte[] key=Base64.decode(value,Base64.NO_WRAP);if(key.length!=32)throw new IllegalStateException("Protected Sync data key is invalid.");return key;}
    private static String aad(String kind,String namespace,String name){return "absolute-sync-v1\u0000"+kind+"\u0000"+namespace+"\u0000"+name;}
    private static String decodeRecord(Context context,String stored,String kind,String namespace)throws Exception{JSONObject outer=new JSONObject(stored);if(!outer.has("__absoluteSyncProtected"))throw new IllegalStateException();JSONObject envelope=outer.getJSONObject("__absoluteSyncProtected");if(!"aes-256-gcm-v1".equals(envelope.getString("protector")))throw new IllegalStateException("Unsupported Sync data protector.");byte[] key=dataKey(context);if(key==null)throw new IllegalStateException("Protected Sync data key is unavailable.");byte[] packed=Base64.decode(envelope.getString("value"),Base64.NO_WRAP),nonce=Arrays.copyOfRange(packed,0,12),ciphertext=Arrays.copyOfRange(packed,12,packed.length);Cipher cipher=Cipher.getInstance("AES/GCM/NoPadding");cipher.init(Cipher.DECRYPT_MODE,new SecretKeySpec(key,"AES"),new GCMParameterSpec(128,nonce));cipher.updateAAD(aad(kind,namespace,envelope.getString("name")).getBytes(StandardCharsets.UTF_8));return new String(cipher.doFinal(ciphertext),StandardCharsets.UTF_8);}
    private static String encodeRecord(Context context,String record,String kind,String namespace,String name)throws Exception{byte[] key=dataKey(context);if(key==null)throw new IllegalStateException();byte[] nonce=new byte[12];new SecureRandom().nextBytes(nonce);Cipher cipher=Cipher.getInstance("AES/GCM/NoPadding");cipher.init(Cipher.ENCRYPT_MODE,new SecretKeySpec(key,"AES"),new GCMParameterSpec(128,nonce));cipher.updateAAD(aad(kind,namespace,name).getBytes(StandardCharsets.UTF_8));byte[] ciphertext=cipher.doFinal(record.toString().getBytes(StandardCharsets.UTF_8)),packed=new byte[nonce.length+ciphertext.length];System.arraycopy(nonce,0,packed,0,nonce.length);System.arraycopy(ciphertext,0,packed,nonce.length,ciphertext.length);return new JSONObject().put("__absoluteSyncProtected",new JSONObject().put("name",name).put("protector","aes-256-gcm-v1").put("value",Base64.encodeToString(packed,Base64.NO_WRAP))).toString();}
}
