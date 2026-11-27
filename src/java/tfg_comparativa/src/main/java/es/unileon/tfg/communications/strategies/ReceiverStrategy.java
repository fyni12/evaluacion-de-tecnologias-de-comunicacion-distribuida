package es.unileon.tfg.communications.strategies;

import java.util.function.Consumer;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Topology;

public abstract class ReceiverStrategy implements AutoCloseable {
    protected final EndpointConfig config;
    protected final Consumer<MessageEnvelope> onMessage;
    protected boolean ready=false;

    protected ReceiverStrategy(EndpointConfig config, Consumer<MessageEnvelope> onMessage) {
        this.config = config;
        this.onMessage = onMessage;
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