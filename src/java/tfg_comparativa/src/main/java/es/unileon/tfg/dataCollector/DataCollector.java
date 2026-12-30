package es.unileon.tfg.dataCollector;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import com.influxdb.v3.client.InfluxDBClient;

/**
 * Buffers up to 10,000 line protocol records and writes batches of up to
 * 1,000 records on a dedicated thread. Partial batches are flushed after
 * one second. Call close to flush pending records and release the client.
 * Failed writes are not retried automatically.
 */
public class DataCollector implements Observer, AutoCloseable {
    private static final int BATCH_MAX_SIZE = 1000;
    private static final int MAX_PENDING_RECORDS = 10000;
    private static final long FLUSH_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final InfluxDBClient dbClient;
    private final Object lock = new Object();
    private final ArrayDeque<String> pending = new ArrayDeque<>();
    private final Thread worker;

    private List<String> failedBatch = List.of();
    private Throwable writeFailure;
    private boolean closing;
    private boolean clientClosed;

    public DataCollector(String host, int port, String database) {
        this(String.format("http://%s:%d", Objects.requireNonNull(host, "host"), port), null, database);
    }

    public DataCollector(String address, char[] token, String database) {
        this(InfluxDBClient.getInstance(
                Objects.requireNonNull(address, "address"),
                token,
                Objects.requireNonNull(database, "database")));
    }

    DataCollector(InfluxDBClient dbClient) {
        this.dbClient = Objects.requireNonNull(dbClient, "dbClient");
        this.worker = new Thread(this::writeLoop, "influx-data-collector");
        this.worker.setDaemon(true);
        this.worker.start();
    }

    /**
     * Queues one line protocol record; InfluxDB validates its full syntax.
     * Throws if the collector is closed, has failed, or its queue is full.
     */
    @Override
    public void onChange(String data) {
        Objects.requireNonNull(data, "data");
        if (data.isBlank() || data.indexOf('\n') >= 0 || data.indexOf('\r') >= 0) {
            throw new IllegalArgumentException("Expected one non-empty line protocol record");
        }

        synchronized (lock) {
            if (writeFailure != null) {
                throw new IllegalStateException("InfluxDB write failed", writeFailure);
            }
            if (closing) {
                throw new IllegalStateException("Data collector is closed");
            }
            if (pending.size() >= MAX_PENDING_RECORDS) {
                throw new IllegalStateException("Data collector queue is full");
            }
            pending.addLast(data);
            lock.notifyAll();
        }
    }

    private void writeLoop() {
        try {
            while (true) {
                List<String> batch = nextBatch();
                if (batch.isEmpty()) {
                    return;
                }
                try {
                    dbClient.writeRecords(batch);
                } catch (RuntimeException | Error failure) {
                    synchronized (lock) {
                        failedBatch = batch;
                        writeFailure = failure;
                        lock.notifyAll();
                    }
                    if (failure instanceof Error fatal) {
                        throw fatal;
                    }
                    return;
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            synchronized (lock) {
                writeFailure = interrupted;
                lock.notifyAll();
            }
        }
    }

    private List<String> nextBatch() throws InterruptedException {
        synchronized (lock) {
            while (pending.isEmpty() && !closing) {
                lock.wait();
            }
            if (pending.isEmpty()) {
                return List.of();
            }

            long deadline = System.nanoTime() + FLUSH_INTERVAL_NANOS;
            while (pending.size() < BATCH_MAX_SIZE && !closing) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    break;
                }
                TimeUnit.NANOSECONDS.timedWait(lock, remaining);
            }

            List<String> batch = new ArrayList<>(Math.min(pending.size(), BATCH_MAX_SIZE));
            while (batch.size() < BATCH_MAX_SIZE && !pending.isEmpty()) {
                batch.add(pending.removeFirst());
            }
            return batch;
        }
    }

    @Override
    public synchronized void close() throws Exception {
        if (clientClosed) {
            return;
        }
        synchronized (lock) {
            closing = true;
            lock.notifyAll();
        }
        try {
            worker.join();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw interrupted;
        }

        Exception closeFailure = null;
        try {
            dbClient.close();
        } catch (Exception failure) {
            closeFailure = failure;
        }
        clientClosed = true;

        if (writeFailure != null) {
            IllegalStateException failure = new IllegalStateException("InfluxDB write failed", writeFailure);
            if (closeFailure != null) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
        if (closeFailure != null) {
            throw closeFailure;
        }
    }

    /**
     * Returns records not confirmed as written after close.
     * The failed batch may have been accepted by the server before the failure.
     */
    public synchronized List<String> getUnconfirmedRecords() {
        if (!clientClosed) {
            throw new IllegalStateException("Close the collector before retrieving unconfirmed records");
        }
        synchronized (lock) {
            List<String> records = new ArrayList<>(failedBatch);
            records.addAll(pending);
            return List.copyOf(records);
        }
    }
}
