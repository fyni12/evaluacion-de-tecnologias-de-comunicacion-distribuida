package es.unileon.tfg.communications.strategies;

import java.time.Instant;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Capability;

public abstract class SenderStrategy implements AutoCloseable {
    protected final Logger LOGGER;
    protected final EndpointConfig config;
    private final AtomicLong seqCounter = new AtomicLong(0);

    public SenderStrategy(EndpointConfig config) {
        this.config = config;
        this.LOGGER = LogManager.getLogger(getClass());
    }

    public abstract Set<Capability> getCapabilities();

    public double start() throws Exception {
        double start_ns = System.nanoTime();

        this.doStart();

        double duration_ns = System.nanoTime() - start_ns;
        return duration_ns / 1_000_000.0; // tiempo en ms

    }

    protected abstract void doStart() throws Exception;

    protected byte[] wrap(byte[] payload, int priority) {
        long seq = seqCounter.incrementAndGet();
        long nowNs = getEpochNanos();
        return new MessageEnvelope(seq, nowNs, priority, payload).pack();
    }

    protected byte[] wrap(byte[] payload) {
        return wrap(payload, 0);
    }

    private static long getEpochNanos() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000_000L + now.getNano();
    }

    public abstract void sendUnicast(byte[] payload, int priority) throws Exception;

    public void sendUnicast(byte[] payload) throws Exception {
        sendUnicast(payload, 0);
    }

    public abstract void sendMulticast(byte[] payload, String group, int priority) throws Exception;

    public void sendMulticast(byte[] payload, String group) throws Exception {
        sendMulticast(payload, group, 0);
    }

    public abstract void sendBroadcast(byte[] payload, int priority) throws Exception;

    public void sendBroadcast(byte[] payload) throws Exception {
        sendBroadcast(payload, 0);
    }

    public abstract void sendTopic(byte[] payload, String topic, int priority) throws Exception;

    public void sendTopic(byte[] payload, String topic) throws Exception {
        sendTopic(payload, topic, 0);
    }

    public abstract void flush(double timeoutSeconds) throws Exception;

    @Override
    public abstract void close() throws Exception;
}