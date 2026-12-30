package es.unileon.tfg;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Reliability;
import es.unileon.tfg.communications.strategies.enums.Topology;
import es.unileon.tfg.dataCollector.DataCollector;
import es.unileon.tfg.dataCollector.observables.CpuObservable;
import es.unileon.tfg.dataCollector.observables.MessageObservable;
import es.unileon.tfg.dataCollector.observables.NetworkObservable;
import es.unileon.tfg.dataCollector.observables.RamObservable;
import es.unileon.tfg.dataCollector.observables.StartTimeObservable;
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
        String extraParamsJson = env("EXTRA_PARAMS", "{}");

        int poolingRate = Integer.parseInt(env("POOLING_RATE", "1"));
        long pollingIntervalMs = TimeUnit.SECONDS.toMillis(Math.max(1, poolingRate));

        String influxHost = env("INFLUXDB_HOST", "localhost");
        int influxPort = Integer.parseInt(env("INFLUXDB_PORT", "8086"));
        String influxDatabase = env("INFLUXDB_DATABASE", "metrics");
        String influxToken = env("INFLUXDB_TOKEN", null);

        String equipment = nodeName != null ? nodeName : (technology != null ? technology + "-" + role : host);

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

        try (DataCollector collector = createCollector(influxHost, influxPort, influxToken, influxDatabase);
                CpuObservable cpuObservable = new CpuObservable(equipment, CpuObservable.DEFAULT_MEASUREMENT, pollingIntervalMs);
                RamObservable ramObservable = new RamObservable(equipment, RamObservable.DEFAULT_MEASUREMENT, pollingIntervalMs);
                NetworkObservable networkObservable = new NetworkObservable(
                        equipment, NetworkObservable.DEFAULT_MEASUREMENT, pollingIntervalMs, null, Map.of())) {
            MessageObservable messageObservable = new MessageObservable(equipment);
            StartTimeObservable startTimeObservable = new StartTimeObservable(equipment);

            cpuObservable.addObserver(collector);
            ramObservable.addObserver(collector);
            networkObservable.addObserver(collector);
            messageObservable.addObserver(collector);
            startTimeObservable.addObserver(collector);

            cpuObservable.start();
            ramObservable.start();
            networkObservable.start();
            startTimeObservable.recordStart();

            switch (role.toLowerCase(Locale.ROOT)) {
                case "sender":
                    byte[] payload = createPayload(messageType, messageSizeBytes, messageText, messagePath);
                    try (SenderStrategy sender = StrategyFactory.createSender(technology, config)) {
                        sender.setMessageObservable(messageObservable);
                        sendMessages(sender, payload, topology, target, priority, messageCount, duration, rate,
                                startTimeObservable);
                    }
                    break;
                case "receiver":
                    try (ReceiverStrategy receiver = StrategyFactory.createReceiver(technology, config,
                            envelope -> logger.debug("Received seq={}", envelope.seqId()))) {
                        receiver.setMessageObservable(messageObservable);
                        String topicOrGroup = topology == Topology.BROADCAST ? null : target;
                        receiver.start(topology, topicOrGroup);
                        logger.info("Receiver started (topology={}, target={})", topology, topicOrGroup);
                        new CountDownLatch(1).await();
                    }
                    break;
                case "broker":
                    try (Broker broker = StrategyFactory.createBroker(technology, config)) {
                        broker.start();
                        logger.info("Broker started ({}:{})", host, port);
                        new CountDownLatch(1).await();
                    }
                    break;
                default:
                    throw new IllegalArgumentException("ROLE must be sender, receiver or broker: " + role);
            }
        }
    }

    private static DataCollector createCollector(String host, int port, String token, String database) {
        if (token != null) {
            return new DataCollector(String.format("http://%s:%d", host, port), token.toCharArray(), database);
        }
        return new DataCollector(host, port, database);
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
            int priority, long messageCount, Duration duration, int rate,
            StartTimeObservable startTimeObservable) throws Exception {
        if (rate < 0 || (duration == null && messageCount < 0)
                || (duration != null && (duration.isNegative() || duration.isZero()))) {
            throw new IllegalArgumentException("RATE and MSG_COUNT must be non-negative; DURATION must be positive");
        }
        long durationNs = duration == null ? 0 : duration.toNanos();
        long intervalNs = rate == 0 ? 0 : TimeUnit.SECONDS.toNanos(1) / rate;

        double startTimeMs = sender.start();
        if (startTimeObservable != null) {
            startTimeObservable.recordStartTimeMs(startTimeMs);
        }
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
