package com.lastrift.game;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class RelayServer {
    private static final String GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    private final int port;
    private ServerSocket ss;
    private final Map<Integer, Conn> conns = new ConcurrentHashMap<>();
    private int next = 0;
    private volatile int host = 0;
    private DatagramSocket ds;
    public static final int DISC_PORT = 8081;

    private static class Conn {
        final Socket sock;
        final OutputStream out;
        int id;
        private final LinkedList<String> q = new LinkedList<>();
        private final LinkedHashMap<Integer, String> lat = new LinkedHashMap<>();
        private boolean dead;
        Conn(Socket s) throws IOException { sock = s; out = s.getOutputStream(); }
        // droppable messages (game state, inputs) keep only the newest per sender
        synchronized void put(int from, String s, boolean droppable) {
            if (droppable) lat.put(from, s); else q.add(s);
            notifyAll();
        }
        synchronized String take() throws InterruptedException {
            while (q.isEmpty() && lat.isEmpty() && !dead) wait();
            if (dead) return null;
            if (!q.isEmpty()) return q.removeFirst();
            Iterator<Map.Entry<Integer, String>> it = lat.entrySet().iterator();
            String v = it.next().getValue();
            it.remove();
            return v;
        }
        synchronized void kill() { dead = true; notifyAll(); }
        void close() { kill(); try { sock.close(); } catch (IOException ignored) { } }
    }

    public RelayServer(int port) { this.port = port; }

    public synchronized void start() throws IOException {
        if (ss != null && !ss.isClosed()) return;
        ss = new ServerSocket();
        ss.setReuseAddress(true);
        ss.bind(new InetSocketAddress(port));
        final ServerSocket s = ss;
        Thread t = new Thread(() -> {
            while (!s.isClosed()) {
                try {
                    final Socket k = s.accept();
                    k.setTcpNoDelay(true);
                    Thread h = new Thread(() -> handle(k));
                    h.setDaemon(true);
                    h.start();
                } catch (IOException e) { break; }
            }
        });
        t.setDaemon(true);
        t.start();
        startDisc();
    }

    // answers "LASTRIFT?" broadcasts so friends can join without typing an IP
    private void startDisc() {
        try {
            ds = new DatagramSocket(null);
            ds.setReuseAddress(true);
            ds.setBroadcast(true);
            ds.bind(new InetSocketAddress(DISC_PORT));
            final DatagramSocket d = ds;
            Thread t = new Thread(() -> {
                byte[] buf = new byte[64];
                while (!d.isClosed()) {
                    try {
                        DatagramPacket p = new DatagramPacket(buf, buf.length);
                        d.receive(p);
                        String m = new String(p.getData(), 0, p.getLength(), StandardCharsets.UTF_8);
                        if (m.startsWith("LASTRIFT?")) {
                            byte[] r = ("LASTRIFT!" + port).getBytes(StandardCharsets.UTF_8);
                            d.send(new DatagramPacket(r, r.length, p.getAddress(), p.getPort()));
                        }
                    } catch (IOException e) { break; }
                }
            });
            t.setDaemon(true);
            t.start();
        } catch (Exception ignored) { }
    }

    // broadcasts on every network and returns "ip:port" for each host that answers
    public static List<String> discover() {
        List<String> out = new ArrayList<>();
        DatagramSocket s = null;
        try {
            s = new DatagramSocket();
            s.setBroadcast(true);
            s.setSoTimeout(250);
            byte[] q = "LASTRIFT?".getBytes(StandardCharsets.UTF_8);
            Set<InetAddress> targets = new LinkedHashSet<>();
            targets.add(InetAddress.getByName("255.255.255.255"));
            try {
                for (NetworkInterface n : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                    if (!n.isUp() || n.isLoopback()) continue;
                    for (InterfaceAddress ia : n.getInterfaceAddresses()) {
                        InetAddress b = ia.getBroadcast();
                        if (b != null) targets.add(b);
                    }
                }
            } catch (SocketException ignored) { }
            long end = System.currentTimeMillis() + 2000, nextSend = 0, firstAt = 0;
            int round = 0;
            byte[] buf = new byte[64];
            while (System.currentTimeMillis() < end) {
                long now = System.currentTimeMillis();
                if (now >= nextSend && round < 5) {
                    for (InetAddress t : targets) {
                        try { s.send(new DatagramPacket(q, q.length, t, DISC_PORT)); } catch (IOException ignored) { }
                    }
                    round++;
                    nextSend = now + 350;
                }
                try {
                    DatagramPacket p = new DatagramPacket(buf, buf.length);
                    s.receive(p);
                    String m = new String(p.getData(), 0, p.getLength(), StandardCharsets.UTF_8);
                    if (m.startsWith("LASTRIFT!")) {
                        String e = p.getAddress().getHostAddress() + ":" + m.substring(9).trim();
                        if (!out.contains(e)) out.add(e);
                        if (firstAt == 0) firstAt = System.currentTimeMillis();
                    }
                } catch (SocketTimeoutException ignored) { } catch (IOException e) { break; }
                if (firstAt != 0 && System.currentTimeMillis() - firstAt > 500) break;
            }
        } catch (Exception ignored) {
        } finally { if (s != null) s.close(); }
        return out;
    }

    public synchronized void stop() {
        try { if (ss != null) ss.close(); } catch (IOException ignored) { }
        if (ds != null) { ds.close(); ds = null; }
        ss = null;
        for (Conn c : conns.values()) c.close();
        conns.clear();
        host = 0;
    }

    private void handle(Socket k) {
        Conn c = null;
        try {
            InputStream raw = new BufferedInputStream(k.getInputStream());
            ByteArrayOutputStream hb = new ByteArrayOutputStream();
            int b, l0 = 0, l1 = 0, l2 = 0, l3 = 0;
            while ((b = raw.read()) >= 0) {
                hb.write(b);
                l0 = l1; l1 = l2; l2 = l3; l3 = b;
                if (l0 == '\r' && l1 == '\n' && l2 == '\r' && l3 == '\n') break;
                if (hb.size() > 8192) return;
            }
            String key = null;
            for (String ln : new String(hb.toByteArray(), StandardCharsets.UTF_8).split("\r\n"))
                if (ln.toLowerCase().startsWith("sec-websocket-key:")) key = ln.substring(18).trim();
            OutputStream o = k.getOutputStream();
            if (key == null) {
                o.write("HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\nLast Rift host is running".getBytes());
                o.flush();
                return;
            }
            String acc = b64(MessageDigest.getInstance("SHA-1").digest((key + GUID).getBytes(StandardCharsets.UTF_8)));
            o.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + acc + "\r\n\r\n").getBytes());
            o.flush();
            c = new Conn(k);
            final Conn cc = c;
            Thread w = new Thread(() -> {
                try { String m; while ((m = cc.take()) != null) frame(cc, 1, m.getBytes(StandardCharsets.UTF_8)); }
                catch (InterruptedException ignored) { }
            });
            w.setDaemon(true);
            w.start();
            int id;
            synchronized (this) {
                id = ++next;
                c.id = id;
                if (host == 0) host = id;
                conns.put(id, c);
            }
            send(c, "{\"t\":\"hello\",\"id\":" + id + ",\"host\":" + (host == id) + "}");
            roster();
            DataInputStream in = new DataInputStream(raw);
            while (true) {
                int b0 = in.read();
                if (b0 < 0) break;
                int b1 = in.read();
                if (b1 < 0) break;
                int op = b0 & 15;
                boolean mk = (b1 & 128) != 0;
                long len = b1 & 127;
                if (len == 126) len = in.readUnsignedShort();
                else if (len == 127) len = in.readLong();
                if (len > 4000000) break;
                byte[] m = new byte[4];
                if (mk) in.readFully(m);
                byte[] p = new byte[(int) len];
                in.readFully(p);
                if (mk) for (int i = 0; i < p.length; i++) p[i] ^= m[i & 3];
                if (op == 8) break;
                if (op == 9) { frame(c, 10, p); continue; }
                if (op != 1) continue;
                route(id, new String(p, StandardCharsets.UTF_8));
            }
        } catch (Exception ignored) {
        } finally {
            if (c != null) leave(c);
            else try { k.close(); } catch (IOException ignored) { }
        }
    }

    private void route(int from, String s) {
        if (!s.startsWith("{\"to\":\"")) return;
        int e = s.indexOf('"', 7);
        if (e < 0) return;
        String to = s.substring(7, e), rest = s.substring(e + 1);
        String body = "{\"from\":" + from + (rest.startsWith(",") ? "," + rest.substring(1) : rest);
        boolean drop = rest.startsWith(",\"t\":\"snap\"") || rest.startsWith(",\"t\":\"in\"");
        if (to.equals("host")) {
            Conn h = conns.get(host);
            if (h != null) h.put(from, body, drop);
        } else if (to.equals("all")) {
            for (Conn c : conns.values()) if (c.id != from) c.put(from, body, drop);
        } else {
            try {
                Conn c = conns.get(Integer.parseInt(to));
                if (c != null) c.put(from, body, drop);
            } catch (NumberFormatException ignored) { }
        }
    }

    private void leave(Conn c) {
        boolean wasHost;
        synchronized (this) {
            conns.remove(c.id);
            wasHost = (c.id == host);
            if (wasHost) host = 0;
        }
        c.close();
        if (wasHost) {
            for (Conn o : conns.values()) { frame(o, 1, "{\"t\":\"hostleft\"}".getBytes(StandardCharsets.UTF_8)); o.close(); }
            conns.clear();
        } else roster();
    }

    private void roster() {
        StringBuilder sb = new StringBuilder();
        for (Integer i : new TreeSet<>(conns.keySet())) { if (sb.length() > 0) sb.append(','); sb.append(i); }
        String m = "{\"t\":\"roster\",\"ids\":[" + sb + "],\"host\":" + host + "}";
        for (Conn c : conns.values()) send(c, m);
    }

    private void send(Conn c, String s) { c.put(0, s, false); }

    private void frame(Conn c, int op, byte[] p) {
        try {
            ByteArrayOutputStream f = new ByteArrayOutputStream();
            f.write(0x80 | op);
            int n = p.length;
            if (n < 126) f.write(n);
            else if (n < 65536) { f.write(126); f.write(n >> 8); f.write(n & 255); }
            else { f.write(127); for (int i = 7; i >= 0; i--) f.write((int) (((long) n >> (8 * i)) & 255)); }
            f.write(p);
            synchronized (c.out) { c.out.write(f.toByteArray()); c.out.flush(); }
        } catch (IOException e) { c.close(); }
    }

    private static String b64(byte[] d) {
        String t = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        StringBuilder o = new StringBuilder();
        for (int i = 0; i < d.length; i += 3) {
            int n = (d[i] & 255) << 16 | (i + 1 < d.length ? (d[i + 1] & 255) << 8 : 0) | (i + 2 < d.length ? d[i + 2] & 255 : 0);
            o.append(t.charAt(n >> 18 & 63)).append(t.charAt(n >> 12 & 63))
             .append(i + 1 < d.length ? t.charAt(n >> 6 & 63) : '=').append(i + 2 < d.length ? t.charAt(n & 63) : '=');
        }
        return o.toString();
    }

    public static List<String> ips() {
        List<String> a = new ArrayList<>(), b = new ArrayList<>();
        try {
            for (NetworkInterface n : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                if (!n.isUp() || n.isLoopback()) continue;
                for (InetAddress x : Collections.list(n.getInetAddresses()))
                    if (x instanceof Inet4Address && !x.isLoopbackAddress()) {
                        String s = x.getHostAddress();
                        (s.startsWith("192.168.") ? a : b).add(s);
                    }
            }
        } catch (SocketException ignored) { }
        a.addAll(b);
        return a;
    }
}
