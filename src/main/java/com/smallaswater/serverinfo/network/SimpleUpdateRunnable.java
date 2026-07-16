package com.smallaswater.serverinfo.network;

import com.smallaswater.serverinfo.ServerInfoMainClass;
import com.smallaswater.serverinfo.servers.ServerInfo;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * 基于MOTD的服务器简单信息更新线程
 *
 * @author SmallasWater
 * Create on 2021/7/13 17:40
 * Package com.smallaswater.serverinfo.runnable
 */
public class SimpleUpdateRunnable implements CancellableServerUpdate {

    private final String name;
    private final String host;
    private final int port;
    private final int socketTimeoutMillis;
    private volatile boolean cancelled;
    private volatile DatagramSocket socket;

    private static final byte[] MOTD_DATA = new byte[]{1, 0, 0, 0, 0, 0, 3, 106, 7, 0, -1, -1, 0, -2, -2, -2, -2, -3, -3, -3, -3, 18, 52, 86, 120, -100, 116, 22, -68};

    SimpleUpdateRunnable(ServerInfo info) {
        this(info, 5000);
    }

    SimpleUpdateRunnable(ServerInfo info, int socketTimeoutMillis) {
        this.name = info.getName();
        this.host = info.getIp();
        this.port = info.getPort();
        this.socketTimeoutMillis = socketTimeoutMillis;
    }

    @Override
    public void run() {
        if (this.cancelled) {
            return;
        }

        DatagramSocket currentSocket = null;
        try {
            currentSocket = new DatagramSocket();
            this.socket = currentSocket;
            if (this.cancelled) {
                currentSocket.close();
                return;
            }
            currentSocket.setSoTimeout(this.socketTimeoutMillis);
            DatagramPacket packet = new DatagramPacket(Arrays.copyOf(MOTD_DATA, 1024), 1024, InetAddress.getByName(this.host), this.port);
            currentSocket.send(packet);
            currentSocket.receive(packet);
            if (!this.cancelled) {
                this.call(this.name, new String(packet.getData(), 35, packet.getLength(), StandardCharsets.UTF_8).split(";"));
            }
        } catch (Exception e) {
            if (!this.cancelled) {
                this.call(this.name, new String[0]);
            }
        } finally {
            if (currentSocket != null) {
                currentSocket.close();
            }
            this.socket = null;
        }
    }

    @Override
    public void cancel() {
        this.cancelled = true;
        DatagramSocket currentSocket = this.socket;
        if (currentSocket != null) {
            currentSocket.close();
        }
    }

    private void call(String name, String[] data) {
        for (ServerInfo info : ServerInfoMainClass.getInstance().getServerInfos()) {
            if (info.getName().equals(name)) {
                info.update(data);
            }
        }
    }

}
