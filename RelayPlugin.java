package com.lastrift.game;

import com.getcapacitor.JSArray;
import com.getcapacitor.JSObject;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.CapacitorPlugin;

@CapacitorPlugin(name = "Relay")
public class RelayPlugin extends Plugin {
    private RelayServer srv;

    @PluginMethod
    public void start(PluginCall call) {
        try {
            if (srv == null) srv = new RelayServer(8080);
            srv.start();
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
        srv = null;
        call.resolve();
    }
}
