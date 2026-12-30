package es.unileon.tfg.communications.strategies;

import java.time.Instant;
import java.util.function.Consumer;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Topology;
import es.unileon.tfg.dataCollector.observables.MessageObservable;

public abstract class ReceiverStrategy implements AutoCloseable {
    protected final EndpointConfig config;
    protected final Consumer<MessageEnvelope> onMessage;
    protected boolean ready=false;
    private volatile MessageObservable messageObservable;

    public ReceiverStrategy(EndpointConfig config, Consumer<MessageEnvelope> onMessage) {
        this(config, onMessage, null);
    }

    public ReceiverStrategy(
            EndpointConfig config,
            Consumer<MessageEnvelope> onMessage,
            MessageObservable messageObservable) {
        this.config = config;
        this.messageObservable = messageObservable;
        this.onMessage = envelope -> {
            long receivedNs = getEpochNanos();
            MessageObservable observable = this.messageObservable;
            if (observable != null) {
                observable.recordReceived(envelope, receivedNs);
            }
            if (onMessage != null) {
                onMessage.accept(envelope);
            }
        };
    }

    public MessageObservable getMessageObservable() {
        return this.messageObservable;
    }

    public void setMessageObservable(MessageObservable messageObservable) {
        this.messageObservable = messageObservable;
    }

    private static long getEpochNanos() {
        Instant now = Instant.now();
        return Math.addExact(Math.multiplyExact(now.getEpochSecond(), 1_000_000_000L), now.getNano());
    }

    public void start(Topology topology, String topicOrGroup) throws Exception{
        doStart(topology, topicOrGroup);
        this.ready=true;
    }

    public void start(Topology topology) throws Exception {
        start(topology, null);
        this.ready=true;
    }

    protected abstract void doStart(Topology topology, String topicOrGroup) throws Exception;

    public boolean isReady(){
        return this.ready;
    }

    @Override
    public void close() throws Exception{
        try{
            this.doClose();
        }finally{
            this.ready=false;
        }

    };
    
    public abstract void doClose() throws Exception; //*pratron template */
}