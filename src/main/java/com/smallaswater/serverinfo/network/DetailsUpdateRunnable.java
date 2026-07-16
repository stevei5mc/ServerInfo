package com.smallaswater.serverinfo.network;

import cn.nukkit.utils.BinaryStream;
import com.smallaswater.serverinfo.ServerInfoMainClass;
import com.smallaswater.serverinfo.servers.ServerInfo;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.Arrays;

/**
 * 基于查询协议的服务器详细信息更新线程
 *
 * @author LT_Name
 */
public class DetailsUpdateRunnable implements CancellableServerUpdate {

    private static final int sessionId = ServerInfoMainClass.RANDOM.nextInt(1000);

    private final String name;
    private final String host;
    private final int port;
    private final int socketTimeoutMillis;
    private volatile boolean cancelled;
    private volatile DatagramSocket socket;

    DetailsUpdateRunnable(ServerInfo info) {
        this(info, 5000);
    }

    DetailsUpdateRunnable(ServerInfo info, int socketTimeoutMillis) {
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

        BinaryStream binaryStream;
        try {
            //handshake 握手包
            binaryStream = new BinaryStream();
            binaryStream.putByte((byte) 0xfe);
            binaryStream.putByte((byte) 0xfd);
            binaryStream.putByte(/*QueryHandler.HANDSHAKE*/ (byte) 0x09);
            binaryStream.putInt(sessionId);
            binaryStream.putByte((byte) 0);
            binaryStream = this.sendAndReceive(binaryStream);
            if (binaryStream.getByte() == (byte) 0x09 && binaryStream.getInt() == sessionId) {
                byte[] token = new byte[] {(byte) binaryStream.getByte(), (byte) binaryStream.getByte(), (byte) binaryStream.getByte(), (byte) binaryStream.getByte()};

                //statistic 统计包
                binaryStream = new BinaryStream();
                binaryStream.putByte((byte) 0xfe);
                binaryStream.putByte((byte) 0xfd);
                binaryStream.putByte(/*QueryHandler.STATISTICS*/ (byte) 0x00);
                binaryStream.putInt(sessionId);
                for (byte t : token) {
                    binaryStream.putByte(t);
                }
                //要求返回长数据类型 FF FF FF 01
                binaryStream.putByte((byte) 0xff);
                binaryStream.putByte((byte) 0xff);
                binaryStream.putByte((byte) 0xff);
                binaryStream.putByte((byte) 0x01);

                binaryStream = this.sendAndReceive(binaryStream);

                if (!this.cancelled && binaryStream.getByte() == (byte) 0x00 && binaryStream.getInt() == sessionId) {
                    this.call(this.name, binaryStream.get());
                }
            } else if (!this.cancelled) {
                this.call(this.name, new byte[0]);
            }
        } catch (Exception e) {
            if (!this.cancelled) {
                this.call(this.name, new byte[0]);
            }
        }
    }

    public BinaryStream sendAndReceive(BinaryStream binaryStream) throws Exception {
        if (this.cancelled) {
            throw new InterruptedException("Server query was cancelled");
        }

        DatagramSocket currentSocket = new DatagramSocket();
        this.socket = currentSocket;
        try {
            if (this.cancelled) {
                throw new InterruptedException("Server query was cancelled");
            }
            currentSocket.setSoTimeout(this.socketTimeoutMillis);
            //19个字节 nk解析完后会剩余8个字节，使其返回长数据类型
            DatagramPacket packet = new DatagramPacket(Arrays.copyOf(binaryStream.getBuffer(), 19), 19, InetAddress.getByName(this.host), this.port);
            currentSocket.send(packet);
            packet = new DatagramPacket(new byte[2048], 2048, InetAddress.getByName(this.host), this.port); //接受数据时重新声明长度
            currentSocket.receive(packet);
            return new BinaryStream(packet.getData());
        } finally {
            currentSocket.close();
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

    private void call(String name, byte[] data) {
        for (ServerInfo info : ServerInfoMainClass.getInstance().getServerInfos()) {
            if (info.getName().equals(name)) {
                info.update(data);
            }
        }
    }

}
