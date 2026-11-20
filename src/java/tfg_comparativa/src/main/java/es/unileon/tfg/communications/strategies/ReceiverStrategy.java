package es.unileon.tfg.communications.strategies;

import java.util.function.Consumer;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Topology;

public abstract class ReceiverStrategy implements AutoCloseable {
    protected final EndpointConfig config;
    protected final Consumer<MessageEnvelope> onMessage;

    protected ReceiverStrategy(EndpointConfig config, Consumer<MessageEnvelope> onMessage) {
        this.config = config;
        this.onMessage = onMessage;
    }

    public abstract void start(Topology topology, String topicOrGroup) throws Exception;

    public void start(Topology topology) throws Exception {
        start(topology, null);
    }

    @Override
    public abstract void close() throws Exception;
}