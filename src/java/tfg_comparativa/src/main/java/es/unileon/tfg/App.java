package es.unileon.tfg;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.grpc.GRPCClient;
import es.unileon.tfg.communications.grpc.GRPCServer;
import es.unileon.tfg.communications.redpanda.KafkaConsumerImpl;
import es.unileon.tfg.communications.redpanda.KafkaProducerImpl;
import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Topology;
import es.unileon.tfg.communications.strategies.enums.TransmissionMode;


public class App {
    private static final Logger logger = LogManager.getLogger(App.class.getName());

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            logger.error("Uso: java -jar app.jar <client|server> [unary|stream]");
            System.exit(1);
        }

        String role = args[0].toLowerCase();
        TransmissionMode mode = (args.length > 1 && args[1].equalsIgnoreCase("unary"))
                ? TransmissionMode.UNARY
                : TransmissionMode.STREAM;

        EndpointConfig config = new EndpointConfig("localhost", 9092);
        config.setMode(mode);

        if ("client".equals(role)) {
            logger.info("Lanzando sender gRPC en modo {}", mode);

            // try-with-resources garantiza la llamada automática a flush() y close() al terminar
            try (SenderStrategy sender = new KafkaProducerImpl(config)) {
                double sessionSetupMs = sender.start();
                logger.info("Sesión establecida en {} ms", String.format("%.3f", sessionSetupMs));

                sender.sendTopic("hola buenas esto es una prueba".getBytes(StandardCharsets.UTF_8), "comms.unicast");
                sender.sendTopic("hola buenas esto es una prueba".getBytes(StandardCharsets.UTF_8), "comms.unicast");
                sender.sendTopic("hola buenas esto es una prueba".getBytes(StandardCharsets.UTF_8), "comms.unicast");
                sender.sendTopic("hola buenas esto es una prueba".getBytes(StandardCharsets.UTF_8), "comms.unicast");
                sender.sendTopic("hola buenas esto es una prueba".getBytes(StandardCharsets.UTF_8), "comms.unicast");
                sender.sendTopic("hola buenas esto es una prueba".getBytes(StandardCharsets.UTF_8), "comms.unicast");
                sender.sendTopic("hola buenas esto es una prueba".getBytes(StandardCharsets.UTF_8), "comms.unicast");
                sender.sendTopic("hola buenas esto es una prueba".getBytes(StandardCharsets.UTF_8), "comms.unicast");
                sender.flush(5.0);
                logger.info("Mensaje enviado correctamente");
            }

        } else if ("server".equals(role)) {
            logger.info("Lanzando receiver gRPC en el puerto {}", config.getPort());

            ReceiverStrategy receiver = new KafkaConsumerImpl(config, envelope -> {
                Instant now = Instant.now();
                long nowNs = now.getEpochSecond() * 1_000_000_000L + now.getNano();
                double latencyMs = (nowNs - envelope.timestampNs()) / 1_000_000.0;

                String contenido = new String(envelope.payload(), StandardCharsets.UTF_8);
                logger.info("Recibido [seq={}] | Latencia E2E={} ms | Payload='{}'",
                        envelope.seqId(),
                        String.format("%.3f", latencyMs),
                        contenido);
            });

            // Cierre ordenado cuando Docker Swarm detenga el contenedor (SIGTERM)
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    logger.info("Deteniendo receiver gRPC...");
                    receiver.close();
                } catch (Exception e) {
                    logger.error("Error cerrando el receiver", e);
                }
            }));

            receiver.start(Topology.UNICAST);
            Thread.currentThread().join();

        } else {
            logger.error("Rol desconocido '{}'. Usa 'client' o 'server'.", role);
            System.exit(1);
        }
    }
}
