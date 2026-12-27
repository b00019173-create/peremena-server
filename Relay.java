// Интернет-сервер «Перемены»: много комнат, вход по коду. Внутри каждой комнаты — тот же NetServer, что и в телефоне.
// Ничего не пишет на диск: переписка живёт в памяти, пока открыта комната.
package tj.peremena.app;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

public class Relay {
    static final int MAX_ROOMS = 50, MAX_CONNS = 400;
    static final long IDLE = 6 * 3600_000L; // пустая комната живёт 6 часов

    static class Room { NetServer s; long seen = System.currentTimeMillis(); }
    static final Map<String, Room> rooms = new HashMap<>();
    static final AtomicInteger conns = new AtomicInteger();

    public static void main(String[] a) throws Exception {
        NetServer.MAX_FRAME = 4 << 20; NetServer.MAX_HIST = 3 << 20; NetServer.MAX_QUEUE = 1 << 20; NetServer.MAX_QUEUES = 3 << 20; NetServer.MAX_OUT = 6 << 20;
        String p = System.getenv("PORT");
        int port = a.length > 0 ? Integer.parseInt(a[0]) : p != null ? Integer.parseInt(p) : 10000;
        ServerSocket ss = new ServerSocket();
        ss.setReuseAddress(true);
        ss.bind(new InetSocketAddress(port));
        System.out.println("Relay on port " + port);
        NetServer.thread("clean", () -> { while (true) { try { Thread.sleep(60_000); } catch (InterruptedException e) { return; } clean(); } });
        while (true) {
            Socket s = ss.accept();
            if (conns.incrementAndGet() > MAX_CONNS) { conns.decrementAndGet(); s.close(); continue; }
            NetServer.thread("conn", () -> { try { serve(s); } catch (Exception ignored) {} finally { conns.decrementAndGet(); try { s.close(); } catch (Exception ignored) {} } });
        }
    }

    static synchronized void clean() {
        long now = System.currentTimeMillis();
        for (Iterator<Room> it = rooms.values().iterator(); it.hasNext(); ) {
            Room r = it.next();
            if (r.s.online() > 0) r.seen = now; else if (now - r.seen > IDLE) it.remove();
        }
    }

    /** m: new — создать, join — войти в существующую, re — вернуться (комната могла пропасть после перезапуска сервера) */
    static synchronized Object enter(String code, String m, String name) {
        if (!code.matches("[A-Z0-9]{6}")) return "noroom";
        Room r = rooms.get(code);
        if (r != null && m.equals("new")) return "busy";
        if (r == null) {
            if (m.equals("join")) return "noroom";
            if (rooms.size() >= MAX_ROOMS) { // место освобождает самая давно пустая комната
                String old = null; long t = Long.MAX_VALUE;
                for (Map.Entry<String, Room> e : rooms.entrySet()) if (e.getValue().s.online() == 0 && e.getValue().seen < t) { t = e.getValue().seen; old = e.getKey(); }
                if (old == null) return "full";
                rooms.remove(old);
            }
            r = new Room();
            r.s = new NetServer(name.isEmpty() ? "Комната" : name.substring(0, Math.min(24, name.length())), 0, null);
            rooms.put(code, r);
        }
        r.seen = System.currentTimeMillis();
        return r.s;
    }

    static String line(InputStream in) throws IOException {
        StringBuilder b = new StringBuilder();
        int c;
        while ((c = in.read()) >= 0 && c != '\n') { if (c != '\r') b.append((char) c); if (b.length() > 8192) throw new IOException("line"); }
        if (c < 0) throw new EOFException();
        return b.toString();
    }

    static void serve(Socket s) throws Exception {
        s.setTcpNoDelay(true);
        s.setSoTimeout(10000);
        s.setSendBufferSize(131072); // чтобы голос не копился в очереди
        DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream(), 32768));
        String[] rq = line(in).split(" ");
        Map<String, String> hd = new HashMap<>();
        String l;
        while (!(l = line(in)).isEmpty() && hd.size() < 100) { int i = l.indexOf(':'); if (i > 0) hd.put(l.substring(0, i).trim().toLowerCase(Locale.ROOT), l.substring(i + 1).trim()); }
        OutputStream o = s.getOutputStream();
        String path = rq.length > 1 ? rq[1] : "/", key = hd.get("sec-websocket-key");
        if (!path.startsWith("/ws?") || key == null) {
            boolean ok = path.equals("/") || path.equals("/health");
            byte[] b = (ok ? "Сервер «Перемены» работает" : "404").getBytes(StandardCharsets.UTF_8);
            o.write(("HTTP/1.1 " + (ok ? "200 OK" : "404 Not Found") + "\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: " + b.length + "\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.UTF_8));
            if (!rq[0].equals("HEAD")) o.write(b);
            o.flush();
            return;
        }
        Map<String, String> q = new HashMap<>();
        for (String kv : path.substring(4).split("&")) { int i = kv.indexOf('='); if (i > 0) q.put(kv.substring(0, i), URLDecoder.decode(kv.substring(i + 1), "UTF-8")); }
        byte[] d = MessageDigest.getInstance("SHA-1").digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.UTF_8));
        o.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + NetServer.b64(d) + "\r\n\r\n").getBytes(StandardCharsets.UTF_8));
        o.flush();
        Object r = enter(q.getOrDefault("r", ""), q.getOrDefault("m", "join"), q.getOrDefault("n", "").replaceAll("\\p{Cntrl}", " ").trim());
        if (r instanceof String) {
            if (r.equals("noroom")) Thread.sleep(1000); // коды не подобрать перебором
            byte[] e = ("E\t" + r).getBytes(StandardCharsets.UTF_8);
            o.write(0x81); o.write(e.length); o.write(e); o.flush();
            Thread.sleep(300);
            return;
        }
        ((NetServer) r).adopt(s, in);
    }
}
