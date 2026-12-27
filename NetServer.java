package tj.peremena.app;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Сервер комнаты. Работает на телефоне, который раздаёт Wi-Fi. Чистая Java без Android —
 * поэтому его же можно запустить на компьютере (tools/DevServer.java) и проверить в браузере.
 *
 * Один порт на всё: первые 4 байта «PRM1» — приложение (кадры [длина:4][данные]),
 * «GET » — браузер (страница приложения, APK или WebSocket).
 *
 * Текстовый кадр: ЗАГОЛОВОК\tполя\nтело(JSON, сервер его не разбирает).
 *  от клиента: H id key inst seq \n профиль | M \n профиль | T кому флаги mid \n тело | C звонок | P
 *  к клиенту:  W номер inst комната | U id номер онлайн \n профиль | T от флаги seq \n тело | A mid | c звонок участники | E код | P
 * Двоичный кадр: первый байт 1 (звук) или 2 (видео); к клиенту добавляется номер отправителя (2 байта).
 */
public class NetServer {
    public static final int PORT = 47820, UDP_PORT = 47821;
    // не final: интернет-сервер (server/Relay.java) ставит меньшие пределы
    static int MAX_FRAME = 12 * 1024 * 1024;
    static long MAX_HIST = 24L * 1024 * 1024, MAX_QUEUE = 8L * 1024 * 1024, MAX_QUEUES = 32L * 1024 * 1024, MAX_OUT = 48L * 1024 * 1024;
    static final int MAX_CLIENTS = 60;

    public interface Files {
        /** null — файла нет */
        InputStream open(String path) throws IOException;
    }

    static class Stored {
        final String mid, from; final byte[] data; final long seq;
        Stored(String mid, String from, byte[] data, long seq) { this.mid = mid; this.from = from; this.data = data; this.seq = seq; }
    }

    static class User {
        String id, key, profile = "{}";
        int n;
        Conn conn;
        final ArrayDeque<Stored> queue = new ArrayDeque<>();
        long queued = 0;
    }

    private final String room, inst = Long.toString(System.nanoTime() & 0x7fffffffffffL, 36);
    private final int port;
    private final Files files;
    private volatile boolean running = false;
    private ServerSocket server;
    private DatagramSocket udp;
    private final Map<String, User> users = new LinkedHashMap<>();
    private final ArrayDeque<Stored> hist = new ArrayDeque<>();
    private long histBytes = 0, queuedAll = 0, seq = 0;
    private int nextN = 1;
    private final Set<Conn> conns = new HashSet<>();

    public NetServer(String room, int port, Files files) {
        this.room = room.replaceAll("[\\t\\n\\r]", " ");
        this.port = port;
        this.files = files;
    }

    public void start() throws IOException {
        server = new ServerSocket();
        server.setReuseAddress(true);
        server.bind(new InetSocketAddress(port));
        running = true;
        thread("srv-accept", this::acceptLoop);
        try {
            udp = new DatagramSocket(null);
            udp.setReuseAddress(true);
            udp.bind(new InetSocketAddress(UDP_PORT));
            thread("srv-udp", this::udpLoop);
        } catch (IOException e) {
            udp = null; // без автопоиска: остаётся подключение к адресу точки доступа
        }
    }

    public void stop() {
        running = false;
        try { if (server != null) server.close(); } catch (Exception ignored) {}
        if (udp != null) udp.close();
        List<Conn> all;
        synchronized (this) { all = new ArrayList<>(conns); }
        for (Conn c : all) c.close();
    }

    synchronized int online() { int n = 0; for (User u : users.values()) if (u.conn != null) n++; return n; }

    /** Интернет-сервер уже принял WebSocket и отдаёт его этой комнате. Возвращается, когда соединение закрылось. */
    void adopt(Socket s, DataInputStream in) {
        Conn c = new Conn(s);
        c.ws = true;
        synchronized (this) { if (conns.size() >= MAX_CLIENTS) { c.close(); return; } conns.add(c); }
        try {
            s.setSoTimeout(30000); // приложение шлёт «P» каждые 5 секунд
            thread("srv-write", c::writeLoop);
            c.wsLoop(in);
        } catch (Exception ignored) {
        } finally { c.close(); gone(c); }
    }

    static void thread(String name, Runnable r) {
        Thread t = new Thread(r, name);
        t.setDaemon(true);
        t.start();
    }

    // ---------- автопоиск ----------
    private void udpLoop() {
        byte[] buf = new byte[256];
        while (running) {
            try {
                DatagramPacket p = new DatagramPacket(buf, buf.length);
                udp.receive(p);
                String s = new String(p.getData(), 0, p.getLength(), StandardCharsets.UTF_8);
                if (!s.startsWith("PRM?") || !local(p.getAddress())) continue;
                int cnt = 0;
                synchronized (this) { for (User u : users.values()) if (u.conn != null) cnt++; }
                byte[] r = ("PRM!\t" + port + "\t" + cnt + "\t" + inst + "\t" + room).getBytes(StandardCharsets.UTF_8);
                udp.send(new DatagramPacket(r, r.length, p.getAddress(), p.getPort()));
            } catch (Exception e) {
                if (!running) return;
            }
        }
    }

    static boolean local(InetAddress a) { return a.isLoopbackAddress() || a.isSiteLocalAddress() || a.isLinkLocalAddress(); }

    private void acceptLoop() {
        while (running) {
            try {
                Socket s = server.accept();
                int n;
                synchronized (this) { n = conns.size(); }
                if (!local(s.getInetAddress()) || n >= MAX_CLIENTS * 3) { s.close(); continue; }
                Conn c = new Conn(s);
                synchronized (this) { conns.add(c); }
                thread("srv-read", c::run);
            } catch (Exception e) {
                if (!running) return;
                try { Thread.sleep(50); } catch (InterruptedException ignored) {}
            }
        }
    }

    // ---------- логика комнаты ----------
    static byte[] utf(String s) { return s.getBytes(StandardCharsets.UTF_8); }

    static boolean goodId(String s) { return s.matches("[a-z0-9]{6,24}"); }

    private byte[] userFrame(User u) { return utf("U\t" + u.id + "\t" + u.n + "\t" + (u.conn != null ? 1 : 0) + "\n" + u.profile); }

    private void others(User me, byte[] f) {
        for (User u : users.values()) if (u != me && u.conn != null) u.conn.send(f, 0);
    }

    private void onFrame(Conn c, byte[] f) {
        if (f.length == 0) return;
        if (f[0] == 1 || f[0] == 2) { media(c, f); return; }
        int nl = -1;
        for (int i = 0; i < f.length && i < 65536; i++) if (f[i] == '\n') { nl = i; break; }
        String head = new String(f, 0, nl < 0 ? f.length : nl, StandardCharsets.UTF_8);
        String[] h = head.split("\t", -1);
        if (h[0].equals("P")) { c.send(utf("P"), 0); return; }
        if (h[0].equals("H")) { hello(c, h, body(f, nl)); return; }
        User me = c.user;
        if (me == null) return;
        switch (h[0]) {
            case "M":
                synchronized (this) { me.profile = body(f, nl); others(me, userFrame(me)); }
                break;
            case "T":
                if (h.length >= 4 && nl > 0) route(me, h[1], h[2], h[3], f, nl);
                break;
            case "C":
                setCall(c, h.length > 1 && goodId(h[1]) ? h[1] : null);
                break;
            default:
        }
    }

    private static String body(byte[] f, int nl) {
        String s = nl < 0 ? "{}" : new String(f, nl + 1, f.length - nl - 1, StandardCharsets.UTF_8);
        return s.length() > 60000 ? "{}" : s;
    }

    private synchronized void hello(Conn c, String[] h, String profile) {
        if (c.user != null || h.length < 5 || !goodId(h[1]) || !goodId(h[2])) return;
        User u = users.get(h[1]);
        if (u != null && !u.key.equals(h[2])) { c.send(utf("E\tid"), 0); return; }
        if (u == null) {
            if (users.size() >= 300) { c.send(utf("E\tfull"), 0); return; }
            u = new User(); u.id = h[1]; u.key = h[2]; u.n = nextN++;
            users.put(u.id, u);
        }
        Conn old = u.conn;
        u.profile = profile;
        u.conn = c;
        c.user = u;
        if (old != null) { setCall(old, null); old.user = null; old.close(); }
        c.send(utf("W\t" + u.n + "\t" + inst + "\t" + room), 0);
        for (User x : users.values()) if (x != u) c.send(userFrame(x), 0);
        long last = 0;
        if (h[3].equals(inst)) try { last = Long.parseLong(h[4]); } catch (NumberFormatException ignored) {}
        for (Stored s : hist) if (s.seq > last) c.send(s.data, 0);
        for (Stored s : u.queue) c.send(s.data, 0);
        queuedAll -= u.queued; u.queue.clear(); u.queued = 0;
        others(u, userFrame(u));
    }

    /** флаги: k — сохранить (для тех, кто не в сети), d — удалить сообщение mid у всех */
    private synchronized void route(User me, String dest, String flags, String mid, byte[] f, int nl) {
        boolean keep = flags.indexOf('k') >= 0, del = flags.indexOf('d') >= 0, all = dest.equals("*");
        long sq = keep && all ? ++seq : 0;
        byte[] head = utf("T\t" + me.id + "\t" + (del ? "d" : "") + "\t" + sq);
        byte[] out = new byte[head.length + f.length - nl];
        System.arraycopy(head, 0, out, 0, head.length);
        System.arraycopy(f, nl, out, head.length, f.length - nl);
        if (del) {
            histBytes -= purge(hist, mid, me.id);
            for (User u : users.values()) { long d = purge(u.queue, mid, me.id); u.queued -= d; queuedAll -= d; }
        }
        if (all) {
            others(me, out);
            if (keep) {
                hist.add(new Stored(del ? "" : mid, me.id, out, sq));
                histBytes += out.length;
                while (histBytes > MAX_HIST || hist.size() > 400) histBytes -= hist.poll().data.length;
            }
        } else {
            for (String id : new HashSet<>(java.util.Arrays.asList(dest.split(",")))) {
                User u = users.get(id);
                if (u == null || u == me) continue;
                if (u.conn != null) u.conn.send(out, 0);
                else if (keep && out.length < MAX_QUEUE) {
                    u.queue.add(new Stored(del ? "" : mid, me.id, out, 0));
                    u.queued += out.length; queuedAll += out.length;
                    while (u.queued > MAX_QUEUE || u.queue.size() > 400 || (queuedAll > MAX_QUEUES && !u.queue.isEmpty())) {
                        int d = u.queue.poll().data.length; u.queued -= d; queuedAll -= d;
                    }
                }
            }
        }
        if (keep && me.conn != null) me.conn.send(utf("A\t" + mid), 0);
    }

    private static long purge(Collection<Stored> q, String mid, String from) {
        long d = 0;
        for (Iterator<Stored> it = q.iterator(); it.hasNext(); ) {
            Stored s = it.next();
            if (s.mid.equals(mid) && s.from.equals(from)) { d += s.data.length; it.remove(); }
        }
        return d;
    }

    // ---------- звонки ----------
    private synchronized void setCall(Conn c, String call) {
        String was = c.call;
        if (was == null ? call == null : was.equals(call)) return;
        c.call = call;
        if (was != null) callState(was);
        if (call != null) callState(call);
    }

    private void callState(String call) {
        StringBuilder sb = new StringBuilder();
        List<Conn> in = new ArrayList<>();
        for (User u : users.values()) if (u.conn != null && call.equals(u.conn.call)) { in.add(u.conn); if (sb.length() > 0) sb.append(','); sb.append(u.id); }
        byte[] f = utf("c\t" + call + "\t" + sb);
        for (Conn x : in) x.send(f, 0);
    }

    private void media(Conn c, byte[] f) {
        byte[] out = null;
        synchronized (this) {
            if (c.user == null || c.call == null) return;
            for (User u : users.values()) {
                Conn x = u.conn;
                if (x == null || x == c || !c.call.equals(x.call)) continue;
                if (out == null) {
                    out = new byte[f.length + 2];
                    out[0] = f[0]; out[1] = (byte) (c.user.n >> 8); out[2] = (byte) c.user.n;
                    System.arraycopy(f, 1, out, 3, f.length - 1);
                }
                x.send(out, f[0]);
            }
        }
    }

    private void gone(Conn c) {
        synchronized (this) {
            conns.remove(c);
            User u = c.user;
            if (u != null && u.conn == c) {
                setCall(c, null);
                u.conn = null;
                others(u, userFrame(u));
            }
            c.user = null;
        }
    }

    // ---------- соединение ----------
    class Conn {
        final Socket s;
        boolean ws = false;
        volatile boolean open = true;
        User user;
        String call;
        private final LinkedBlockingQueue<byte[]> q = new LinkedBlockingQueue<>();
        private final AtomicInteger vq = new AtomicInteger(), aq = new AtomicInteger();
        private final AtomicLong bytes = new AtomicLong();

        Conn(Socket s) { this.s = s; }

        /** kind: 0 — обычное, 1 — звук, 2 — видео (лишние кадры выбрасываем, чтобы звонок не отставал) */
        void send(byte[] f, int kind) {
            if (!open) return;
            if (kind == 2 && vq.get() >= 4 || kind == 1 && aq.get() >= 25) return;
            if (bytes.get() > MAX_OUT) { close(); return; }
            if (kind == 2) vq.incrementAndGet(); else if (kind == 1) aq.incrementAndGet();
            bytes.addAndGet(f.length);
            q.add(f);
        }

        void close() {
            open = false;
            try { s.close(); } catch (Exception ignored) {}
            q.add(new byte[0]);
        }

        void run() {
            try {
                s.setTcpNoDelay(true);
                s.setSoTimeout(15000);
                DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream(), 65536));
                byte[] m = new byte[4];
                in.readFully(m);
                String magic = new String(m, StandardCharsets.US_ASCII);
                if (magic.equals("PRM1")) {
                    s.setSoTimeout(20000);
                    thread("srv-write", this::writeLoop);
                    while (open) {
                        int len = in.readInt();
                        if (len < 0 || len > MAX_FRAME) throw new IOException("frame");
                        byte[] f = new byte[len];
                        in.readFully(f);
                        onFrame(this, f);
                    }
                } else if (magic.equals("GET ")) http(in);
            } catch (Exception ignored) {
            } finally {
                close();
                gone(this);
            }
        }

        private void writeLoop() {
            try {
                OutputStream o = new java.io.BufferedOutputStream(s.getOutputStream(), 65536);
                while (true) {
                    byte[] f = q.take();
                    if (!open) return;
                    bytes.addAndGet(-f.length);
                    if (f[0] == 2) vq.decrementAndGet(); else if (f[0] == 1) aq.decrementAndGet();
                    int n = f.length;
                    if (ws) {
                        o.write(0x80 | (f[0] < 0x20 ? 2 : 1));
                        if (n < 126) o.write(n);
                        else if (n < 65536) { o.write(126); o.write(n >> 8); o.write(n); }
                        else { o.write(127); for (int i = 0; i < 4; i++) o.write(0); o.write(n >> 24); o.write(n >> 16); o.write(n >> 8); o.write(n); }
                    } else { o.write(n >> 24); o.write(n >> 16); o.write(n >> 8); o.write(n); }
                    o.write(f);
                    if (q.isEmpty()) o.flush();
                }
            } catch (Exception e) { close(); }
        }

        private String line(InputStream in) throws IOException {
            ByteArrayOutputStream b = new ByteArrayOutputStream();
            int c;
            while ((c = in.read()) >= 0 && c != '\n') { if (c != '\r') b.write(c); if (b.size() > 8192) throw new IOException("line"); }
            if (c < 0 && b.size() == 0) throw new EOFException();
            return b.toString("UTF-8");
        }

        private void http(DataInputStream in) throws Exception {
            String path = line(in).split(" ")[0];
            Map<String, String> hd = new HashMap<>();
            String l;
            while (!(l = line(in)).isEmpty() && hd.size() < 60) { int i = l.indexOf(':'); if (i > 0) hd.put(l.substring(0, i).trim().toLowerCase(java.util.Locale.ROOT), l.substring(i + 1).trim()); }
            OutputStream o = s.getOutputStream();
            int qm = path.indexOf('?');
            if (qm >= 0) path = path.substring(0, qm);
            String key = hd.get("sec-websocket-key");
            if (path.equals("/ws") && key != null) {
                String origin = hd.get("origin"), host = hd.get("host");
                if (origin != null && !origin.equals("http://" + host)) { o.write(utf("HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n")); return; }
                byte[] d = MessageDigest.getInstance("SHA-1").digest(utf(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"));
                o.write(utf("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + b64(d) + "\r\n\r\n"));
                o.flush();
                ws = true;
                s.setSoTimeout(80000); // браузер в фоне шлёт «P» редко
                thread("srv-write", this::writeLoop);
                wsLoop(in);
                return;
            }
            if (path.equals("/")) path = "/index.html";
            InputStream f = path.contains("..") ? null : files.open(path.substring(1));
            if (f == null) { o.write(utf("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")); return; }
            try (InputStream fi = f) {
                o.write(utf("HTTP/1.1 200 OK\r\nContent-Type: " + mime(path) + "\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n"));
                byte[] b = new byte[32768];
                int n;
                while ((n = fi.read(b)) > 0) o.write(b, 0, n);
                o.flush();
                s.shutdownOutput();
            }
        }

        private void wsLoop(DataInputStream in) throws IOException {
            ByteArrayOutputStream acc = new ByteArrayOutputStream();
            while (open) {
                int b0 = in.readUnsignedByte(), b1 = in.readUnsignedByte(), op = b0 & 15;
                long len = b1 & 127;
                if (len == 126) len = in.readUnsignedShort(); else if (len == 127) len = in.readLong();
                if (len < 0 || len + acc.size() > MAX_FRAME || (b1 & 128) == 0) throw new IOException("ws");
                byte[] mask = new byte[4];
                in.readFully(mask);
                byte[] d = new byte[(int) len];
                in.readFully(d);
                for (int i = 0; i < d.length; i++) d[i] ^= mask[i & 3];
                if (op == 8) return;
                if (op >= 9) continue;
                acc.write(d);
                if ((b0 & 128) != 0) { byte[] f = acc.toByteArray(); acc.reset(); onFrame(this, f); }
            }
        }
    }

    static String mime(String p) {
        if (p.endsWith(".html")) return "text/html; charset=utf-8";
        if (p.endsWith(".js")) return "text/javascript; charset=utf-8";
        if (p.endsWith(".css")) return "text/css; charset=utf-8";
        if (p.endsWith(".png")) return "image/png";
        if (p.endsWith(".apk")) return "application/vnd.android.package-archive";
        return "application/octet-stream";
    }

    static String b64(byte[] d) { // java.util.Base64 есть только с Android 8
        String a = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < d.length; i += 3) {
            int v = (d[i] & 255) << 16 | (i + 1 < d.length ? (d[i + 1] & 255) << 8 : 0) | (i + 2 < d.length ? d[i + 2] & 255 : 0);
            sb.append(a.charAt(v >> 18)).append(a.charAt(v >> 12 & 63)).append(i + 1 < d.length ? a.charAt(v >> 6 & 63) : '=').append(i + 2 < d.length ? a.charAt(v & 63) : '=');
        }
        return sb.toString();
    }
}
