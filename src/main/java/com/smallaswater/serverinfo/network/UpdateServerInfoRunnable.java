package com.smallaswater.serverinfo.network;

import com.smallaswater.serverinfo.ServerInfoMainClass;
import com.smallaswater.serverinfo.servers.ServerInfo;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * @author SmallasWater
 * Create on 2021/7/14 9:03
 * Package com.smallaswater.serverinfo.network
 */
public class UpdateServerInfoRunnable implements Runnable {

    private final boolean useDetails;
    private final int socketTimeoutMillis;
    private final int maxOutstandingQueries;
    private final ThreadPoolExecutor executor;
    private final ConcurrentMap<String, CancellableServerUpdate> outstandingQueries = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicInteger nextServerIndex = new AtomicInteger();

    public UpdateServerInfoRunnable() {
        this(
                "Details".equalsIgnoreCase(ServerInfoMainClass.getInstance().getConfig().getString("UpdateInfoProvide")),
                Math.max(1, ServerInfoMainClass.getInstance().getConfig().getInt("Network.max-concurrent-queries", 8)),
                Math.max(0, ServerInfoMainClass.getInstance().getConfig().getInt("Network.queue-capacity", 256)),
                Math.max(1, ServerInfoMainClass.getInstance().getConfig().getInt("Network.socket-timeout-millis", 5000))
        );
    }

    public UpdateServerInfoRunnable(boolean useDetails, int maxConcurrency, int queueCapacity, int socketTimeoutMillis) {
        if (maxConcurrency < 1) {
            throw new IllegalArgumentException("maxConcurrency must be greater than zero");
        }
        if (queueCapacity < 0) {
            throw new IllegalArgumentException("queueCapacity cannot be negative");
        }
        if (socketTimeoutMillis < 1) {
            throw new IllegalArgumentException("socketTimeoutMillis must be greater than zero");
        }

        this.useDetails = useDetails;
        this.socketTimeoutMillis = socketTimeoutMillis;
        this.maxOutstandingQueries = maxConcurrency + queueCapacity;
        BlockingQueue<Runnable> queue = queueCapacity == 0
                ? new SynchronousQueue<>()
                : new ArrayBlockingQueue<>(queueCapacity);
        this.executor = new ThreadPoolExecutor(
                maxConcurrency,
                maxConcurrency,
                60L,
                TimeUnit.SECONDS,
                queue,
                new QueryThreadFactory(),
                new ThreadPoolExecutor.AbortPolicy()
        );
        this.executor.allowCoreThreadTimeOut(true);
    }

    @Override
    public void run() {
        if (this.closed.get()) {
            return;
        }

        List<ServerInfo> serverInfos = new ArrayList<>(ServerInfoMainClass.getInstance().getServerInfos());
        if (serverInfos.isEmpty()) {
            return;
        }

        int startIndex = Math.floorMod(
                this.nextServerIndex.getAndAdd(Math.max(1, this.maxOutstandingQueries)),
                serverInfos.size()
        );
        for (int i = 0; i < serverInfos.size(); i++) {
            this.submit(serverInfos.get((startIndex + i) % serverInfos.size()));
        }
    }

    public boolean submit(ServerInfo info) {
        if (this.closed.get()) {
            return false;
        }

        String queryKey = queryKey(info);
        CancellableServerUpdate query = this.useDetails
                ? new DetailsUpdateRunnable(info, this.socketTimeoutMillis)
                : new SimpleUpdateRunnable(info, this.socketTimeoutMillis);
        if (this.outstandingQueries.putIfAbsent(queryKey, query) != null) {
            return false;
        }
        if (this.closed.get()) {
            this.outstandingQueries.remove(queryKey, query);
            query.cancel();
            return false;
        }

        try {
            this.executor.execute(() -> {
                try {
                    query.run();
                } finally {
                    this.outstandingQueries.remove(queryKey, query);
                }
            });
            if (this.closed.get()) {
                query.cancel();
                return false;
            }
            return true;
        } catch (RejectedExecutionException ignored) {
            this.outstandingQueries.remove(queryKey, query);
            return false;
        }
    }

    public void shutdown() {
        if (!this.closed.compareAndSet(false, true)) {
            return;
        }
        for (CancellableServerUpdate query : this.outstandingQueries.values()) {
            query.cancel();
        }
        this.executor.shutdownNow();
        this.outstandingQueries.clear();
    }

    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        return this.executor.awaitTermination(timeout, unit);
    }

    private static String queryKey(ServerInfo info) {
        return info.getName() + '\0' + info.getIp() + ':' + info.getPort();
    }

    private static final class QueryThreadFactory implements ThreadFactory {

        private final AtomicInteger threadNumber = new AtomicInteger();

        @Override
        public Thread newThread(Runnable runnable) {
            Thread thread = new Thread(runnable, "ServerInfo-Query-" + this.threadNumber.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    }
}

interface CancellableServerUpdate extends Runnable {

    void cancel();
}
