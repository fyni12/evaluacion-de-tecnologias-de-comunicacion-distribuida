package es.unileon.tfg.communications.strategies;

import java.time.Instant;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Capability;
import es.unileon.tfg.dataCollector.observables.MessageObservable;

public abstract class SenderStrategy implements AutoCloseable {
    protected final Logger LOGGER;
    protected final EndpointConfig config;
    private final AtomicLong seqCounter = new AtomicLong(0);
    private volatile MessageObservable messageObservable;

    public SenderStrategy(EndpointConfig config) {
        this(config, null);
    }

    public SenderStrategy(EndpointConfig config, MessageObservable messageObservable) {
        this.config = config;
        this.LOGGER = LogManager.getLogger(getClass());
        this.messageObservable = messageObservable;
    }

    public MessageObservable getMessageObservable() {
        return this.messageObservable;
    }

    public void setMessageObservable(MessageObservable messageObservable) {
        this.messageObservable = messageObservable;
    }

    public abstract Set<Capability> getCapabilities();

    public double start() throws Exception {
        double start_ns = System.nanoTime();

        this.doStart();

        double duration_ns = System.nanoTime() - start_ns;
        return duration_ns / 1_000_000.0; // tiempo en ms

    }

    protected abstract void doStart() throws Exception;

    protected MessageEnvelope createEnvelope(byte[] payload, int priority) {
        long seq = seqCounter.incrementAndGet();
        long nowNs = getEpochNanos();
        return new MessageEnvelope(seq, nowNs, priority, payload);
    }

    protected byte[] wrap(byte[] payload, int priority) {
        return createEnvelope(payload, priority).pack();
    }

    protected byte[] wrap(byte[] payload) {
        return wrap(payload, 0);
    }

    protected void recordSent(MessageEnvelope envelope) {
        MessageObservable observable = this.messageObservable;
        if (observable != null) {
            observable.recordSent(envelope);
        }
    }

    private static long getEpochNanos() {
        Instant now = Instant.now();
        return Math.addExact(Math.multiplyExact(now.getEpochSecond(), 1_000_000_000L), now.getNano());
    }

    public final void sendUnicast(byte[] payload, int priority) throws Exception {
        MessageEnvelope envelope = createEnvelope(payload, priority);
        doSendUnicast(envelope);
        recordSent(envelope);
    }

    public final void sendUnicast(byte[] payload) throws Exception {
        sendUnicast(payload, 0);
    }

    protected abstract void doSendUnicast(MessageEnvelope envelope) throws Exception;

    public final void sendMulticast(byte[] payload, String group, int priority) throws Exception {
        MessageEnvelope envelope = createEnvelope(payload, priority);
        doSendMulticast(envelope, group);
        recordSent(envelope);
    }

    public final void sendMulticast(byte[] payload, String group) throws Exception {
        sendMulticast(payload, group, 0);
    }

    protected abstract void doSendMulticast(MessageEnvelope envelope, String group) throws Exception;

    public final void sendBroadcast(byte[] payload, int priority) throws Exception {
        MessageEnvelope envelope = createEnvelope(payload, priority);
        doSendBroadcast(envelope);
        recordSent(envelope);
    }

    public final void sendBroadcast(byte[] payload) throws Exception {
        sendBroadcast(payload, 0);
    }

    protected abstract void doSendBroadcast(MessageEnvelope envelope) throws Exception;

    public final void sendTopic(byte[] payload, String topic, int priority) throws Exception {
        MessageEnvelope envelope = createEnvelope(payload, priority);
        doSendTopic(envelope, topic);
        recordSent(envelope);
    }

    public final void sendTopic(byte[] payload, String topic) throws Exception {
        sendTopic(payload, topic, 0);
    }

    protected abstract void doSendTopic(MessageEnvelope envelope, String topic) throws Exception;

    public abstract void flush(double timeoutSeconds) throws Exception;

    @Override
    public abstract void close() throws Exception;
}