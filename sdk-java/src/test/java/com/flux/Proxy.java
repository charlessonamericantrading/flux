package com.flux;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Entre el SDK y el broker: puede tragarse lo que contesta el broker y cortar las conexiones. */
final class Proxy implements AutoCloseable {

    private final ServerSocket server;
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private volatile boolean down;
    private volatile boolean mute;

    Proxy(int brokerPort) throws IOException {
        server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        daemon(() -> {
            while (!server.isClosed()) {
                try {
                    Socket client = server.accept();
                    if (down) {
                        client.close();
                        continue;
                    }
                    Socket broker = new Socket(InetAddress.getLoopbackAddress(), brokerPort);
                    sockets.add(client);
                    sockets.add(broker);
                    daemon(() -> pipe(client, broker, false));
                    daemon(() -> pipe(broker, client, true));
                } catch (IOException e) {
                    // cerrado
                }
            }
        });
    }

    String url() {
        return "nats://127.0.0.1:" + server.getLocalPort();
    }

    /** Lo que conteste el broker a partir de ahora no llega. Termina con {@link #cut}: el hueco rompe el protocolo. */
    void mute() {
        mute = true;
    }

    /** Corta lo que haya; las conexiones nuevas pasan. */
    void cut() {
        mute = false;
        sockets.forEach(Proxy::quietly);
        sockets.clear();
    }

    void down() {
        down = true;
        cut();
    }

    void up() {
        down = false;
    }

    private void pipe(Socket from, Socket to, boolean fromBroker) {
        try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
            byte[] buffer = new byte[8192];
            for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
                if (!(fromBroker && mute)) {
                    out.write(buffer, 0, n);
                    out.flush();
                }
            }
        } catch (IOException e) {
            // cortada
        } finally {
            quietly(from);
            quietly(to);
        }
    }

    private static void quietly(Socket s) {
        try {
            s.close();
        } catch (IOException e) {
            // nada
        }
    }

    private static void daemon(Runnable r) {
        Thread t = new Thread(r, "proxy");
        t.setDaemon(true);
        t.start();
    }

    @Override
    public void close() throws IOException {
        server.close();
        cut();
    }
}
