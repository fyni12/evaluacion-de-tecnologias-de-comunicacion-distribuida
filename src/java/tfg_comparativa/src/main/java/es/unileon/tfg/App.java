package es.unileon.tfg;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Topology;
import es.unileon.tfg.communications.strategies.enums.TransmissionMode;
import es.unileon.tfg.communications.zmq.ZmqBroker;
import es.unileon.tfg.communications.zmq.ZmqClient;
import es.unileon.tfg.communications.zmq.ZmqReceiver;

public class App {
    private static final Logger logger = LogManager.getLogger(App.class.getName());

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            logger.error("Uso: java -jar app.jar <broker|server|client> [unary|stream]");
            System.exit(1);
        }

        String role = args[0].toLowerCase();
        TransmissionMode mode = (args.length > 1 && args[1].equalsIgnoreCase("unary"))
                ? TransmissionMode.UNARY
                : TransmissionMode.STREAM;

        // Puerto base 5555 (front: 5555..5558, back: 5565..5568) en local
        EndpointConfig config = new EndpointConfig("127.0.0.1", 5555);
        config.setMode(mode);
        // Si quieres probar con CurveZMQ descomenta:
        // config.setUseEncryption(true);

        if ("broker".equals(role)) {
            logger.info("Lanzando ZmqBroker en el puerto base {}", config.getPort());
            ZmqBroker broker = new ZmqBroker(config);

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    logger.info("Deteniendo ZmqBroker...");
                    broker.close();
                } catch (Exception e) {
                    logger.error("Error cerrando el broker", e);
                }
            }));

            // Bloquea el hilo principal hasta Ctrl+C o SIGTERM
            broker.start();

        } else if ("server".equals(role)) {
            String targetId = "receiver-1";
            config.setExtraParams(Map.of("targetId", targetId));
            logger.info("Lanzando ZmqReceiver '{}' conectando a {}:{}", targetId, config.getHost(), config.getPort());

            ReceiverStrategy receiver = new ZmqReceiver(config, envelope -> {
                Instant now = Instant.now();
                long nowNs = now.getEpochSecond() * 1_000_000_000L + now.getNano();
                double latencyMs = (nowNs - envelope.timestampNs()) / 1_000_000.0;

                String contenido = new String(envelope.payload(), StandardCharsets.UTF_8);
                logger.info("Recibido [seq={}] | Latencia E2E={} ms | Payload='{}'",
                        envelope.seqId(),
                        String.format("%.3f", latencyMs),
                        contenido);
            });

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    logger.info("Deteniendo ZmqReceiver...");
                    receiver.close();
                } catch (Exception e) {
                    logger.error("Error cerrando el receiver", e);
                }
            }));

            // Como ZmqReceiver.doStart() entra directamente en loop(), este hilo ya queda bloqueado aquí
            receiver.start(Topology.UNICAST);

        } else if ("client".equals(role)) {
            String targetId = "receiver-1";
            config.setExtraParams(Map.of("targetId", targetId));
            logger.info("Lanzando ZmqClient en modo {} hacia '{}'", mode, targetId);

            try (SenderStrategy sender = new ZmqClient(config)) {
                double sessionSetupMs = sender.start();
                logger.info("Sesión establecida en {} ms", String.format("%.3f", sessionSetupMs));

                sender.sendUnicast("hola buenas esto es una prueba".getBytes(StandardCharsets.UTF_8));

                sender.flush(5.0);
                logger.info("Mensaje enviado correctamente");
            }

        } else {
            logger.error("Rol desconocido '{}'. Usa 'broker', 'server' o 'client'.", role);
            System.exit(1);
        }
    }
}