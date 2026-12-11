package es.unileon.tfg;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.cyclonedds.CycloneDDSPublisher;
import es.unileon.tfg.communications.cyclonedds.CycloneDDSSubscriber;
import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Reliability;
import es.unileon.tfg.communications.strategies.enums.Topology;


public class App {
    private static final Logger logger = LogManager.getLogger(App.class.getName());

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            logger.error("Uso: <pub|sub> [unicast|multicast|broadcast|pubsub] [topicOrGroup]");
            System.exit(1);
        }

        String role = args[0].toLowerCase();
        Topology topology = (args.length > 1)
                ? Topology.valueOf(args[1].trim().toUpperCase())
                : Topology.UNICAST;
        String topicOrGroup = (args.length > 2) ? args[2] : "default-group";

        EndpointConfig config = new EndpointConfig(null, 0);
        config.setReliablability(Reliability.YES);
        config.setPersistent(true);

        if ("pub".equals(role) || "client".equals(role)) {
            logger.info("Lanzando publisher CycloneDDS (topología: {}, destino: {})", topology, topicOrGroup);

            // try-with-resources garantiza la llamada automática a close() (que hace flush()) al terminar
            try (SenderStrategy sender = new CycloneDDSPublisher(config)) {
                double sessionSetupMs = sender.start();
                logger.info("Sesión CycloneDDS establecida en {} ms", String.format("%.3f", sessionSetupMs));

                // Breve espera para descubrimiento SPDP/SEDP en pruebas locales
                Thread.sleep(500);

                byte[] payload = ("hola buenas esto es una prueba (" + topology + ")")
                        .getBytes(StandardCharsets.UTF_8);

                switch (topology) {
                    case UNICAST -> sender.sendUnicast(payload);
                    case MULTICAST -> sender.sendMulticast(payload, topicOrGroup);
                    case BROADCAST -> sender.sendBroadcast(payload);
                    case PUBSUB -> sender.sendTopic(payload, topicOrGroup);
                }

                sender.flush(5.0);
                logger.info("Mensaje enviado correctamente");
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
                }
            }));

            receiver.start(topology, topicOrGroup);
            Thread.currentThread().join();

        } else {
            logger.error("Rol desconocido '{}'. Usa 'pub' (o 'client') o 'sub' (o 'server').", role);
            System.exit(1);
        }
    }
}
