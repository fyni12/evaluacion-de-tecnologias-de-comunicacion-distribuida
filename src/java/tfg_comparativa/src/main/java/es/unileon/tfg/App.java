package es.unileon.tfg;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.BitSet;
import java.util.concurrent.CountDownLatch;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.fastapi.FastApiReceiver;
import es.unileon.tfg.communications.fastapi.FastApiSender;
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
    private static final int FASTAPI_MESSAGE_COUNT = 10_000;

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            logger.error("Uso: <client|server> [unary|stream] o fastapi <client|server>");
            System.exit(1);
        }

        if ("fastapi".equalsIgnoreCase(args[0])) {
            runFastApi(args);
            return;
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
            try (SenderStrategy sender = new GRPCClient(config, "SENDER1")) {
                double sessionSetupMs = sender.start();
                logger.info("Sesión establecida en {} ms", String.format("%.3f", sessionSetupMs));

                sender.sendUnicast("hola buenas esto es una prueba".getBytes(StandardCharsets.UTF_8));
             
                sender.flush(5.0);
                logger.info("Mensaje enviado correctamente");
            }

        } else if ("server".equals(role)) {
            logger.info("Lanzando receiver gRPC en el puerto {}", config.getPort());

            ReceiverStrategy receiver = new GRPCServer(config, envelope -> {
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

    private static void runFastApi(String[] args) throws Exception {
        if (args.length != 2 || (!"client".equalsIgnoreCase(args[1])
                && !"server".equalsIgnoreCase(args[1]))) {
            throw new IllegalArgumentException("Uso: fastapi <client|server>");
        }

        EndpointConfig config = new EndpointConfig("localhost", 8000);
        config.getExtraParams().put("unicastName", "receiver-1");

        if ("client".equalsIgnoreCase(args[1])) {
            try (FastApiSender sender = new FastApiSender(config)) {
                double sessionSetupMs = sender.start();
                logger.info("Sender FastAPI conectado en {} ms", String.format("%.3f", sessionSetupMs));
                for (int i = 1; i <= FASTAPI_MESSAGE_COUNT; i++) {
                    sender.sendUnicast(("Mensaje " + i).getBytes(StandardCharsets.UTF_8));
                    if (i % 1000 == 0) {
                        logger.info("Mensajes enviados: {}/{}", i, FASTAPI_MESSAGE_COUNT);
                    }
                }
                logger.info("Enviados {} mensajes al servidor FastAPI", FASTAPI_MESSAGE_COUNT);
            }
        } else {
            CountDownLatch completed = new CountDownLatch(1);
            BitSet received = new BitSet(FASTAPI_MESSAGE_COUNT);
            try (FastApiReceiver receiver = new FastApiReceiver(config, envelope -> {
                long seq = envelope.seqId();
                if (seq < 1 || seq > FASTAPI_MESSAGE_COUNT) {
                    logger.warn("Secuencia fuera de rango: {}", seq);
                    return;
                }
                int index = (int) seq - 1;
                if (received.get(index)) {
                    logger.warn("Mensaje duplicado: seq={}", seq);
                    return;
                }
                received.set(index);
                int count = received.cardinality();
                if (count % 1000 == 0) {
                    logger.info("Mensajes recibidos: {}/{}", count, FASTAPI_MESSAGE_COUNT);
                }
                if (count == FASTAPI_MESSAGE_COUNT) {
                    completed.countDown();
                }
            })) {
                receiver.start(Topology.UNICAST);
                logger.info("Receiver iniciado; esperando la conexión WebSocket y los mensajes");
                completed.await();
                logger.info("Recibidos {} mensajes distintos", FASTAPI_MESSAGE_COUNT);
            }
        }
    }
}
