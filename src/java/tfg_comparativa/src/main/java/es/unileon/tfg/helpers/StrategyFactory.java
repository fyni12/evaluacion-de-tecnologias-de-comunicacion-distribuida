package es.unileon.tfg.helpers;

import java.util.Locale;
import java.util.function.Consumer;

import es.unileon.tfg.communications.cyclonedds.CycloneDDSPublisher;
import es.unileon.tfg.communications.cyclonedds.CycloneDDSSubscriber;
import es.unileon.tfg.communications.fastapi.FastApiReceiver;
import es.unileon.tfg.communications.fastapi.FastApiSender;
import es.unileon.tfg.communications.grpc.GRPCClient;
import es.unileon.tfg.communications.grpc.GRPCReceiver;
import es.unileon.tfg.communications.grpc.GRPCServer;
import es.unileon.tfg.communications.rabbitmq.RabbitMQPublisher;
import es.unileon.tfg.communications.rabbitmq.RabbitMQReceiver;
import es.unileon.tfg.communications.redpanda.KafkaConsumerImpl;
import es.unileon.tfg.communications.redpanda.KafkaProducerImpl;
import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.zmq.ZmqBroker;
import es.unileon.tfg.communications.zmq.ZmqClient;
import es.unileon.tfg.communications.zmq.ZmqReceiver;

/**
 * Creates the sender, receiver or broker of a technology, without starting it.
 */
public final class StrategyFactory {

    private StrategyFactory() {
    }

    public static SenderStrategy createSender(String technology, EndpointConfig config) {
        return switch (normalize(technology)) {
            case "grpc" -> new GRPCClient(config);
            case "redpanda" -> new KafkaProducerImpl(config);
            case "rabbitmq" -> new RabbitMQPublisher(config);
            case "zeromq" -> new ZmqClient(config);
            case "cyclonedds" -> new CycloneDDSPublisher(config);
            case "fastapi" -> new FastApiSender(config);
            default -> throw unknown(technology);
        };
    }

    public static ReceiverStrategy createReceiver(String technology, EndpointConfig config,
            Consumer<MessageEnvelope> onMessage) {
        return switch (normalize(technology)) {
            case "grpc" -> new GRPCReceiver(config, onMessage);
            case "redpanda" -> new KafkaConsumerImpl(config, onMessage);
            case "rabbitmq" -> new RabbitMQReceiver(config, onMessage);
            case "zeromq" -> new ZmqReceiver(config, onMessage);
            case "cyclonedds" -> new CycloneDDSSubscriber(config, onMessage);
            case "fastapi" -> new FastApiReceiver(config, onMessage);
            default -> throw unknown(technology);
        };
    }

    /** Only gRPC and ZeroMQ have a Java broker. */
    public static Broker createBroker(String technology, EndpointConfig config) {
        
        return switch (normalize(technology)) {
            case "grpc" -> {
                GRPCServer server = new GRPCServer(config);
                yield new Broker() {
                    @Override
                    public void start() throws Exception {
                        server.start();
                    }

                    @Override
                    public void close() throws Exception {
                        server.close();
                    }
                };
            }
            case "zeromq" -> {
                ZmqBroker broker = new ZmqBroker(config);
                yield new Broker() {
                    @Override
                    public void start() throws Exception {
                        broker.start();
                    }

                    @Override
                    public void close() throws Exception {
                        broker.close();
                    }
                };
            }
            case "redpanda", "rabbitmq", "fastapi", "cyclonedds" -> throw new UnsupportedOperationException(
                    "There is no Java broker for " + technology);
            default -> throw unknown(technology);
        };
    }

    private static String normalize(String technology) {
        if (technology == null) {
            throw new IllegalArgumentException("TECHNOLOGY is not set");
        }
        return technology.toLowerCase(Locale.ROOT);
    }

    private static IllegalArgumentException unknown(String technology) {
        return new IllegalArgumentException("Unknown technology: " + technology);
    }
}
