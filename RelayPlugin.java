package com.lastrift.game;

import android.content.Context;
import android.net.wifi.WifiManager;
import com.getcapacitor.JSArray;
import com.getcapacitor.JSObject;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.CapacitorPlugin;

@CapacitorPlugin(name = "Relay")
public class RelayPlugin extends Plugin {
    private RelayServer srv;
    private WifiManager.MulticastLock ml;

    @PluginMethod
    public void start(PluginCall call) {
        try {
            if (srv == null) srv = new RelayServer(8080);
            srv.start();
            try {
                WifiManager w = (WifiManager) getContext().getApplicationContext().getSystemService(Context.WIFI_SERVICE);
                ml = w.createMulticastLock("lastrift");
                ml.setReferenceCounted(false);
                ml.acquire();
            } catch (Exception ignored) { }
            JSObject r = new JSObject();
            r.put("port", 8080);
            JSArray a = new JSArray();
            for (String ip : RelayServer.ips()) a.put(ip);
            r.put("ips", a);
            call.resolve(r);
        } catch (Exception e) {
            call.reject("Could not start host: " + e.getMessage());
        }
    }

    @PluginMethod
    public void stop(PluginCall call) {
        if (srv != null) srv.stop();
        try { if (ml != null && ml.isHeld()) ml.release(); } catch (Exception ignored) { }
        srv = null;
        call.resolve();
    }

    @PluginMethod
    public void discover(final PluginCall call) {
        new Thread(() -> {
            JSObject r = new JSObject();
            JSArray a = new JSArray();
            for (String h : RelayServer.discover()) {
                try {
                    String[] p = h.split(":");
                    JSObject o = new JSObject();
                    o.put("ip", p[0]);
                    o.put("port", Integer.parseInt(p[1]));
                    a.put(o);
                } catch (Exception ignored) { }
            }
            r.put("hosts", a);
            call.resolve(r);
        }).start();
    }
}
