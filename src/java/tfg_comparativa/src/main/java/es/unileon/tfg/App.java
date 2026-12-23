package es.unileon.tfg;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.rabbitmq.RabbitMQPublisher;
import es.unileon.tfg.communications.rabbitmq.RabbitMQReceiver;
import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Topology;


public class App {
    private static final Logger logger = LogManager.getLogger(App.class.getName());

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            logger.error("Uso: java -jar app.jar <publisher|subscriber>");
            System.exit(1);
        }

        String role = args[0].toLowerCase();
        EndpointConfig config = new EndpointConfig("localhost", 5672);

        if ("client".equals(role) || "publisher".equals(role)) {
            logger.info("Lanzando publisher RabbitMQ hacia {}:{}", config.getHost(), config.getPort());

            // try-with-resources garantiza la llamada automática a close() al terminar
            try (SenderStrategy sender = new RabbitMQPublisher(config)) {
                double sessionSetupMs = sender.start();
                logger.info("Sesión establecida en {} ms", String.format("%.3f", sessionSetupMs));

                sender.sendUnicast("hola buenas esto es una prueba".getBytes(StandardCharsets.UTF_8));
                sender.sendBroadcast("mensaje broadcast de prueba".getBytes(StandardCharsets.UTF_8));

                sender.flush(5.0);
                logger.info("Mensajes enviados correctamente");
            }

        } else if ("server".equals(role) || "subscriber".equals(role)) {
            logger.info("Lanzando subscriber RabbitMQ en {}:{}", config.getHost(), config.getPort());

            ReceiverStrategy receiver = new RabbitMQReceiver(config, envelope -> {
                Instant now = Instant.now();
                long nowNs = now.getEpochSecond() * 1_000_000_000L + now.getNano();
                double latencyMs = (nowNs - envelope.timestampNs()) / 1_000_000.0;

                String contenido = new String(envelope.payload(), StandardCharsets.UTF_8);
                logger.info("Recibido [seq={}] | Latencia E2E={} ms | Payload='{}'",
                        envelope.seqId(),
                        String.format("%.3f", latencyMs),
                        contenido);
            });

            // Cierre ordenado cuando Docker Swarm o Ctrl+C detenga el proceso (SIGTERM)
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    logger.info("Deteniendo subscriber RabbitMQ...");
                    receiver.close();
                } catch (Exception e) {
                    logger.error("Error cerrando el subscriber", e);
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
            logger.error("Rol desconocido '{}'. Usa 'publisher' (o 'client') o 'subscriber' (o 'server').", role);
            System.exit(1);
        }
    }
}