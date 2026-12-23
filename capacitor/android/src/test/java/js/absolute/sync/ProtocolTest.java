package js.absolute.sync;

import org.junit.Test;
import org.mozilla.javascript.Context;
import java.nio.file.*;

public class ProtocolTest {
    @Test public void claimsAndRecovery() throws Exception {
        Context js=Context.enter();
        try {
            js.setOptimizationLevel(-1);
            js.setLanguageVersion(Context.VERSION_ES6);
            String fixture=new String(Files.readAllBytes(Paths.get("../native/fixture.js")), "UTF-8");
            Object result=js.evaluateString(js.initSafeStandardObjects(),NativeProtocol.SOURCE+"\n"+fixture,"fixture",1,null);
            org.junit.Assert.assertEquals("ok", Context.toString(result));
        }finally{Context.exit();}
    }
}
