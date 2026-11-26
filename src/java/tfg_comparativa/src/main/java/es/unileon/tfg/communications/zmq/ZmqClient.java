package es.unileon.tfg.communications.zmq;

import java.util.Set;

import es.unileon.tfg.communications.redpanda.KafkaProducerImpl;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Capability;
import zmq.ZMQ;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.zeromq.SocketType;
import org.zeromq.ZContext;
import org.zeromq.ZMQ.Socket;

public class ZmqClient extends SenderStrategy {

    private static final Logger LOGGER = LogManager.getLogger(KafkaProducerImpl.class.getName());


    private ZContext context;

    private Socket pubSocket;
    private Socket reqSocket;
    /*
        necesitamos sockets
        - para la sincronizacion cliente servidor
        - para comunicaciones unicast
        - para comunicaciones multicast
        - para comunicaciones pubsub con posibilidad de no poner grupo por lo que sea broadcast
    
    */

    protected ZmqClient(EndpointConfig config) {
        super(config);
    }

    @Override
    public Set<Capability> getCapabilities() {
        return Set.of(
                Capability.UNICAST,
                Capability.MULTICAST,
                Capability.BROADCAST,
                Capability.PUBSUB,
                Capability.NATIVE_ENCRYPTION);
    }

    @Override
    public double start() throws Exception {
        LOGGER.info("Starting ZMQ client");
        double start_ns = System.nanoTime();

        try{
            this.context=new ZContext();
            this.pubSocket=this.context.createSocket(SocketType.PUB);
            this.reqSocket=this.context.createSocket(SocketType.REQ);

            //no me queda claro cuantos sockets tengo que crear, se que para el pubsub y broadcast me llega con una conexion
            //pero para multicast no me queda nada claro


           
            
            


        }catch(Exception e){

            //TODO

        }
        
        
        

        double duration_ns = System.nanoTime() - start_ns;
        LOGGER.info(" ZMQ client initiaized");
        return duration_ns / 100_000_000.0; 
        
    }

    @Override
    public void sendUnicast(byte[] payload, int priority) throws Exception {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'sendUnicast'");
    }

    @Override
    public void sendMulticast(byte[] payload, String group, int priority) throws Exception {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'sendMulticast'");
    }

    @Override
    public void sendBroadcast(byte[] payload, int priority) throws Exception {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'sendBroadcast'");
    }

    @Override
    public void sendTopic(byte[] payload, String topic, int priority) throws Exception {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'sendTopic'");
    }

    @Override
    public void flush(double timeoutSeconds) throws Exception {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'flush'");
    }

    @Override
    public void close() throws Exception {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'close'");
    }

}
