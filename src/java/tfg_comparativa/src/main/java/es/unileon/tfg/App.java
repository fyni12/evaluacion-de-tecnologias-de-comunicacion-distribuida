package es.unileon.tfg;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Reliability;
import es.unileon.tfg.communications.strategies.enums.Topology;
import es.unileon.tfg.helpers.Broker;
import es.unileon.tfg.helpers.EndpointConfigBuilder;
import es.unileon.tfg.helpers.StrategyFactory;

public class App {
    private static final Logger logger = LogManager.getLogger(App.class.getName());

    public static void main(String[] args) throws Exception {
        // Set by the orchestrator from the lab file (see labs/example.yaml)
        String technology = env("TECHNOLOGY", null);
        String nodeName = env("NODE_NAME", null);
        String role = env("ROLE", "");                   // sender | receiver | broker
        String host = env("HOST", "localhost");
        int port = Integer.parseInt(env("PORT", "0"));

        Topology topology = Topology.valueOf(env("TOPOLOGY", "pubsub").toUpperCase(Locale.ROOT));
        String target = env("TARGET", "bench");

        String messageType = env("MSG_TYPE", "random");  // random | msg | file
        long messageSizeBytes = parseSize(env("MSG_SIZE", "200B"));
        String messageText = env("MSG_TEXT", null);
        String messagePath = env("MSG_PATH", null);

        // DURATION replaces MSG_COUNT when set
        Duration duration = parseDuration(env("DURATION", null));
        long messageCount = Long.parseLong(env("MSG_COUNT", duration == null ? "10000" : "0"));
        int rate = Integer.parseInt(env("RATE", "0"));   // 0 = maximum

        Reliability reliability = Reliability.valueOf(env("RELIABILITY", "AT_LEAST_ONE").toUpperCase(Locale.ROOT));
        boolean persistent = Boolean.parseBoolean(env("PERSISTENT", "false"));
        int priority = Integer.parseInt(env("PRIORITY", "0"));
        String ttl = env("TTL_MS", null);
        Integer ttlMs = ttl == null ? null : Integer.valueOf(ttl);

        boolean security = Boolean.parseBoolean(env("SECURITY", "false"));
        String certPath = env("CERT_PATH", null);
        String keyPath = env("KEY_PATH", null);
        String caPath = env("CA_PATH", null);
        String authToken = env("AUTH_TOKEN", null);

        String metrics = env("METRICS", "");             // comma-separated
        String extraParamsJson = env("EXTRA_PARAMS", "{}");

        EndpointConfigBuilder builder = new EndpointConfigBuilder()
                .host(host)
                .port(port)
                .reliability(reliability)
                .persistent(persistent)
                .ttlMs(ttlMs)
                .extraParamsJson(extraParamsJson);
        if (security) {
            builder.security(certPath, keyPath, caPath, authToken);
        }
        if (topology == Topology.UNICAST) {
            builder.unicastName(target);
        }
        EndpointConfig config = builder.build();

        switch (role.toLowerCase(Locale.ROOT)) {
            case "sender":
                byte[] payload = createPayload(messageType, messageSizeBytes, messageText, messagePath);
                try (SenderStrategy sender = StrategyFactory.createSender(technology, config)) {
                    sendMessages(sender, payload, topology, target, priority, messageCount, duration, rate);
                }
                break;
            case "receiver":
                ReceiverStrategy receiver = StrategyFactory.createReceiver(technology, config,
                        envelope -> logger.debug("Received seq={}", envelope.seqId())); // TODO: Collect receive metrics.
                break;
            case "broker":
                Broker broker = StrategyFactory.createBroker(technology, config);
                break;
            default:
                throw new IllegalArgumentException("ROLE must be sender, receiver or broker: " + role);
        }
    }

    static byte[] createPayload(String type, long sizeBytes, String text, String path) throws Exception {
        return switch (type.toLowerCase(Locale.ROOT)) {
            case "random" -> {
                if (sizeBytes < 0 || sizeBytes > Integer.MAX_VALUE) {
                    throw new IllegalArgumentException("MSG_SIZE must fit in a byte array");
                }
                byte[] payload = new byte[(int) sizeBytes];
                new Random().nextBytes(payload);
                yield payload;
            }
            case "msg" -> {
                if (text == null) {
                    throw new IllegalArgumentException("MSG_TEXT is required for MSG_TYPE=msg");
                }
                yield text.getBytes(StandardCharsets.UTF_8);
            }
            case "file" -> {
                if (path == null) {
                    throw new IllegalArgumentException("MSG_PATH is required for MSG_TYPE=file");
                }
                yield Files.readAllBytes(Path.of(path));
            }
            default -> throw new IllegalArgumentException("MSG_TYPE must be random, msg or file: " + type);
        };
    }

    static void sendMessages(SenderStrategy sender, byte[] payload, Topology topology, String target,
            int priority, long messageCount, Duration duration, int rate) throws Exception {
        if (rate < 0 || (duration == null && messageCount < 0)
                || (duration != null && (duration.isNegative() || duration.isZero()))) {
            throw new IllegalArgumentException("RATE and MSG_COUNT must be non-negative; DURATION must be positive");
        }
        long durationNs = duration == null ? 0 : duration.toNanos();
        long intervalNs = rate == 0 ? 0 : TimeUnit.SECONDS.toNanos(1) / rate;

        double startTimeMs = sender.start();
        // TODO: Store startTimeMs as the connection_time metric.
        logger.debug("Sender started in {} ms", startTimeMs);

        long startedAt = System.nanoTime();
        long sent = 0;
        while (duration == null ? sent < messageCount : System.nanoTime() - startedAt < durationNs) {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Sender interrupted");
            }
            long sendStartedAt = System.nanoTime();
            switch (topology) {
                case UNICAST -> sender.sendUnicast(payload, priority);
                case MULTICAST -> sender.sendMulticast(payload, target, priority);
                case BROADCAST -> sender.sendBroadcast(payload, priority);
                case PUBSUB -> sender.sendTopic(payload, target, priority);
            }
            sent++;
            long waitNs = intervalNs - (System.nanoTime() - sendStartedAt);
            if (duration != null) {
                waitNs = Math.min(waitNs, durationNs - (System.nanoTime() - startedAt));
            } else if (sent == messageCount) {
                break;
            }
            if (waitNs > 0) {
                TimeUnit.NANOSECONDS.sleep(waitNs);
            }
        }
        sender.flush(10.0);
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value.trim();
    }

    /** Parses sizes such as "200B", "32KB" or "1MB" (1 KB = 1024 bytes). */
    static long parseSize(String size) {
        String value = size.trim().toUpperCase(Locale.ROOT);
        long unit = 1;
        if (value.endsWith("KB")) {
            unit = 1024;
        } else if (value.endsWith("MB")) {
            unit = 1024 * 1024;
        }
        return Long.parseLong(value.replaceFirst("[KM]?B$", "").trim()) * unit;
    }

    /** Parses durations such as "60s", "5m" or "1h"; null means not set. */
    static Duration parseDuration(String duration) {
        return duration == null ? null : Duration.parse("PT" + duration);
    }
}
