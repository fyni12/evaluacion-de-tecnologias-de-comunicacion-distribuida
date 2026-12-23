package es.unileon.tfg;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.BitSet;
import java.util.concurrent.CountDownLatch;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.cyclonedds.CycloneDDSPublisher;
import es.unileon.tfg.communications.cyclonedds.CycloneDDSSubscriber;
import es.unileon.tfg.communications.fastapi.FastApiReceiver;
import es.unileon.tfg.communications.fastapi.FastApiSender;
import es.unileon.tfg.communications.grpc.GRPCClient;
import es.unileon.tfg.communications.grpc.GRPCReceiver;
import es.unileon.tfg.communications.grpc.GRPCServer;
import es.unileon.tfg.communications.redpanda.KafkaConsumerImpl;
import es.unileon.tfg.communications.redpanda.KafkaProducerImpl;
import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Reliability;
import es.unileon.tfg.communications.strategies.enums.Topology;


public class App {
    private static final Logger logger = LogManager.getLogger(App.class.getName());
    private static final int FASTAPI_MESSAGE_COUNT = 10_000;
    private static final int GRPC_MESSAGE_COUNT = 100_000;

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            logger.error("Uso: <client|server> [unary|stream] | fastapi <client|server> | grpc <broker|receiver|client>");
            System.exit(1);
        }

        if ("fastapi".equalsIgnoreCase(args[0])) {
            runFastApi(args);
            return;
        }

        if ("grpc".equalsIgnoreCase(args[0])) {
            runGrpc(args);
            return;
        }

        String role = args[0].toLowerCase();
        Topology topology = (args.length > 1)
                ? Topology.valueOf(args[1].trim().toUpperCase())
                : Topology.UNICAST;
        String topicOrGroup = (args.length > 2) ? args[2] : "default-group";
        int count = (args.length > 3) ? Integer.parseInt(args[3]) : 1;
        String historyMode = (args.length > 4) ? args[4].trim().toLowerCase() : "keep_last";
        int historyDepth = (args.length > 5) ? Integer.parseInt(args[5]) : 10;

        EndpointConfig config = new EndpointConfig(null, 0);
        config.setReliablability(Reliability.YES);
        config.setPersistent(true);
        config.getExtraParams().put("unicastName", "receiver-1");
        config.getExtraParams().put("historyKind", "keep_all".equals(historyMode) ? "KEEP_ALL" : "KEEP_LAST");
        config.getExtraParams().put("historyDepth", historyDepth);

        if ("pub".equals(role) || "client".equals(role)) {
            logger.info("Lanzando publisher CycloneDDS (topología: {}, destino: {}, count: {}, history: {})",
                    topology, topicOrGroup, count, historyMode);

            // try-with-resources garantiza la llamada automática a close() (que hace flush()) al terminar
            try (SenderStrategy sender = new CycloneDDSPublisher(config)) {
                double sessionSetupMs = sender.start();
                logger.info("Sesión CycloneDDS establecida en {} ms", String.format("%.3f", sessionSetupMs));

                long sendStartNs = System.nanoTime();
                for (int i = 1; i <= count; i++) {
                    byte[] payload = ("Hola mundo #" + i).getBytes(StandardCharsets.UTF_8);

                    switch (topology) {
                        case UNICAST -> sender.sendUnicast(payload);
                        case MULTICAST -> sender.sendMulticast(payload, topicOrGroup);
                        case BROADCAST -> sender.sendBroadcast(payload);
                        case PUBSUB -> sender.sendTopic(payload, topicOrGroup);
                    }
                }

                sender.flush(10.0);
                double sendElapsedMs = (System.nanoTime() - sendStartNs) / 1_000_000.0;
                logger.info("{} mensajes enviados y confirmados en {} ms",
                        count, String.format("%.3f", sendElapsedMs));
            }

        } else if ("sub".equals(role) || "server".equals(role)) {
            logger.info("Lanzando subscriber CycloneDDS (topología: {}, destino: {}, + broadcast)",
                    topology, topicOrGroup);

            ReceiverStrategy receiver = new CycloneDDSSubscriber(config, envelope -> {
                Instant now = Instant.now();
                long nowNs = now.getEpochSecond() * 1_000_000_000L + now.getNano();
                double latencyMs = (nowNs - envelope.timestampNs()) / 1_000_000.0;

                String contenido = new String(envelope.payload(), StandardCharsets.UTF_8);
                logger.info("Recibido [seq={}] | Latencia E2E={} ms | Payload='{}'",
                        envelope.seqId(),
                        String.format("%.3f", latencyMs),
                        contenido);
            });

            // Cierre ordenado cuando Docker Swarm o Ctrl+C detengan el proceso
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    logger.info("Deteniendo subscriber CycloneDDS...");
                    receiver.close();
                } catch (Exception e) {
                    logger.error("Error cerrando el subscriber", e);
                    logger.error("Error cerrando el subscriber", e);
                }
            }));

            receiver.start(topology, topicOrGroup);
            Thread.currentThread().join();

        } else {
            logger.error("Rol desconocido '{}'. Usa 'pub' (o 'client') o 'sub' (o 'server').", role);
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

    private static void runGrpc(String[] args) throws Exception {
        if (args.length < 2) {
            throw new IllegalArgumentException("Uso: grpc <broker|receiver|client> [count]");
        }

        String role = args[1].toLowerCase();
        int messageCount = (args.length >= 3) ? Integer.parseInt(args[2]) : GRPC_MESSAGE_COUNT;

        EndpointConfig config = new EndpointConfig("localhost", 50051);
        config.getExtraParams().put("unicastName", "receiver-1");

        switch (role) {
            case "broker", "server" -> {
                GRPCServer broker = new GRPCServer(config);
                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    try {
                        logger.info("Deteniendo broker gRPC...");
                        broker.close();
                    } catch (Exception e) {
                        logger.error("Error cerrando broker gRPC", e);
                    }
                }));
                broker.start();
                logger.info("Broker gRPC escuchando en localhost:50051");
                Thread.currentThread().join();
            }
            case "receiver", "sub" -> {
                CountDownLatch completed = new CountDownLatch(1);
                BitSet received = new BitSet(messageCount);
                long[] firstReceiveNs = { 0L };

                try (GRPCReceiver receiver = new GRPCReceiver(config, envelope -> {
                    long seq = envelope.seqId();
                    if (seq < 1 || seq > messageCount) {
                        logger.warn("Secuencia fuera de rango: {}", seq);
                        return;
                    }
                    int index = (int) seq - 1;
                    if (received.get(index)) {
                        logger.warn("Mensaje duplicado: seq={}", seq);
                        return;
                    }
                    if (firstReceiveNs[0] == 0L) {
                        firstReceiveNs[0] = System.nanoTime();
                    }
                    received.set(index);
                    int count = received.cardinality();
                    if (count % 10_000 == 0) {
                        logger.info("Mensajes gRPC recibidos: {}/{}", count, messageCount);
                    }
                    if (count == messageCount) {
                        completed.countDown();
                    }
                })) {
                    receiver.start(Topology.UNICAST);
                    logger.info("GRPCReceiver iniciado; esperando {} mensajes...", messageCount);
                    completed.await();
                    double elapsedMs = (System.nanoTime() - firstReceiveNs[0]) / 1_000_000.0;
                    logger.info("Recibidos {} mensajes distintos en {} ms",
                            messageCount, String.format("%.3f", elapsedMs));
                }
            }
            case "client", "pub" -> {
                try (GRPCClient sender = new GRPCClient(config)) {
                    double sessionSetupMs = sender.start();
                    logger.info("Sender gRPC conectado en {} ms", String.format("%.3f", sessionSetupMs));

                    long sendStartNs = System.nanoTime();
                    for (int i = 1; i <= messageCount; i++) {
                        sender.sendUnicast(("Mensaje " + i).getBytes(StandardCharsets.UTF_8));
                        if (i % 10_000 == 0) {
                            logger.info("Mensajes gRPC enviados: {}/{}", i, messageCount);
                        }
                    }
                    double elapsedMs = (System.nanoTime() - sendStartNs) / 1_000_000.0;
                    logger.info("Enviados {} mensajes al broker gRPC en {} ms",
                            messageCount, String.format("%.3f", elapsedMs));
                }
            }
            default -> throw new IllegalArgumentException(
                    "Rol gRPC desconocido '" + role + "'. Usa: broker, receiver o client");
        }
    }
}
