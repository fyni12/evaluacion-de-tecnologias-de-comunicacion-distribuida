package es.unileon.tfg.communications.rabbitmq;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Capability;
import es.unileon.tfg.communications.strategies.enums.Reliability;

import com.rabbitmq.client.amqp.BackOffDelayPolicy;
import com.rabbitmq.client.amqp.Environment;
import com.rabbitmq.client.amqp.Management;
import com.rabbitmq.client.amqp.Message;
import com.rabbitmq.client.amqp.Publisher;
import com.rabbitmq.client.amqp.Publisher.Callback;
import com.rabbitmq.client.amqp.impl.AmqpEnvironmentBuilder;
import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.ConnectionBuilder;

public class RabbitMQPublisher extends SenderStrategy {

    private static final String EXCHANGE_NAME = "PUBSUB_EXCHANGE";

    private Environment environment;
    private Connection connection;
    private Publisher publisher;

    private final ConcurrentHashMap<Long, Message> pendingMessages = new ConcurrentHashMap<>();
    private final BlockingQueue<Message> failedMessagesQueue = new LinkedBlockingQueue<>();
    private final AtomicInteger inFlight = new AtomicInteger(0);
    private ExecutorService retryExecutor;

    private final Callback callback = ctx -> {
        Message msg = ctx.message();
        Long seq = (msg.messageId() != null) ? msg.messageIdAsLong() : null;

        if (ctx.status() == Publisher.Status.ACCEPTED) {
            if (seq != null) {
                pendingMessages.remove(seq);
            }
            inFlight.decrementAndGet();
            return;
        }

        LOGGER.warn("Mensaje fallido (status={}, seq={}): {}",
                ctx.status(),
                seq,
                ctx.failureCause() != null ? ctx.failureCause().getMessage() : "sin causa");

        if (shouldRetry() && seq != null && pendingMessages.remove(seq) != null) {
            if (!failedMessagesQueue.offer(msg)) {
                LOGGER.error("No se pudo encolar el mensaje {} para reenvío", seq);
                inFlight.decrementAndGet();
            }
        } else {
            if (seq != null) {
                pendingMessages.remove(seq);
            }
            inFlight.decrementAndGet();
        }
    };

    public RabbitMQPublisher(EndpointConfig config) {
        super(config);
    }

    @Override
    public Set<Capability> getCapabilities() {
        return Set.of(Capability.BROADCAST, Capability.UNICAST, Capability.MULTICAST, Capability.NATIVE_ENCRYPTION,
                Capability.PERSISTENCE, Capability.PUBSUB, Capability.QOS_PRIORITY, Capability.QOS_TTL,
                Capability.STREAMING);
    }

    @Override
    protected void doStart() throws Exception {
        LOGGER.info("Starting RabbitMQ publisher...");
        environment = new AmqpEnvironmentBuilder().build();

        boolean isEncrypted = this.config.isUseEncryption();
        String saslMechanism = this.config.getExtraParams()
                .getOrDefault("rabbitMQSaslMechanism", "PLAIN").toString().trim().toUpperCase();
        boolean useExternalSasl = isEncrypted && "EXTERNAL".equals(saslMechanism);

        String uri;
        if (useExternalSasl) {
            if (this.config.getCertPath() == null || this.config.getCertPath().isBlank()
                    || this.config.getKeyPath() == null || this.config.getKeyPath().isBlank()) {
                throw new IllegalArgumentException(
                        "certPath and keyPath are required for RabbitMQ SASL EXTERNAL authentication");
            }
            uri = String.format("amqps://%s:%d", this.config.getHost(), this.config.getPort());
        } else {
            Object rawUser = this.config.getExtraParams().get("rabbitMQUser");
            Object rawPassword = this.config.getExtraParams().get("rabbitMQPassword");
            String user = rawUser != null ? rawUser.toString().trim() : (isEncrypted ? "" : "guest");
            String password = rawPassword != null ? rawPassword.toString() : (isEncrypted ? "" : "guest");
            if (isEncrypted && (user.isEmpty() || password.isEmpty() || "guest".equalsIgnoreCase(user))) {
                throw new IllegalArgumentException(
                        "Non-default rabbitMQUser and rabbitMQPassword (or rabbitMQSaslMechanism=EXTERNAL) are required when useEncryption=true");
            }
            String scheme = isEncrypted ? "amqps" : "amqp";
            uri = String.format("%s://%s:%s@%s:%d", scheme, user, password, this.config.getHost(),
                    this.config.getPort());
        }

        ConnectionBuilder builder = environment.connectionBuilder().uri(uri);
        if (useExternalSasl) {
            builder.saslMechanism(ConnectionBuilder.SASL_MECHANISM_EXTERNAL);
        }

        builder.recovery()
                .activated(true)
                .topology(true)
                .backOffDelayPolicy(BackOffDelayPolicy.fixed(Duration.ofSeconds(10)));

        if (isEncrypted) {
            boolean verifyHost = Boolean.parseBoolean(
                    this.config.getExtraParams().getOrDefault("rabbitMQVerifyHost", "true").toString());
            if (!verifyHost) {
                throw new IllegalArgumentException(
                        "Disabling TLS hostname verification (rabbitMQVerifyHost=false) is not allowed");
            }

            var tls = builder.tls().hostnameVerification(true);
            javax.net.ssl.SSLContext sslContext = RabbitMQTlsSupport.buildContext(this.config);
            if (sslContext != null) {
                tls.sslContext(sslContext);
            }
        }
        connection = builder.build();

        try (Management management = connection.management()) {
            management.exchange(EXCHANGE_NAME).type(Management.ExchangeType.TOPIC).autoDelete(false).declare();
        }

        this.publisher = connection.publisherBuilder().publishTimeout(Duration.ofSeconds(10)).build();
        startRetryWorker();

        LOGGER.info("RabbitMQ publisher started");
    }

    @Override
    public void sendUnicast(byte[] payload, int priority) throws Exception {
        sendWithRoutingKey(payload, this.config.getExtraParams().getOrDefault("unicastName", "receiver-1").toString(),
                priority);
    }

    @Override
    public void sendMulticast(byte[] payload, String group, int priority) throws Exception {
        sendWithRoutingKey(payload, "multicast." + group, priority);
    }

    @Override
    public void sendBroadcast(byte[] payload, int priority) throws Exception {
        sendWithRoutingKey(payload, "broadcast", priority);
    }

    @Override
    public void sendTopic(byte[] payload, String topic, int priority) throws Exception {
        sendWithRoutingKey(payload, "topic." + topic, priority);
    }

    private void sendWithRoutingKey(byte[] payload, String routingKey, int priority) {
        if (this.publisher == null) {
            throw new IllegalStateException("El publisher no está inicializado, llama a start()");
        }

        byte[] packet = this.wrap(payload, priority);
        long seq = ByteBuffer.wrap(packet).getLong();

        Message msg = publisher.message(packet)
                .toAddress().exchange(EXCHANGE_NAME).key(routingKey).message()
                .durable(this.config.isPersistent())
                .priority((byte) priority);

        if (this.config.getDefaultTtlMs() != null) {
            msg.ttl(Duration.ofMillis(this.config.getDefaultTtlMs()));
        }

        publishWithTracking(seq, msg);
    }

    @Override
    public void flush(double timeoutSeconds) throws Exception {
        long deadline = System.nanoTime() + (long) (Math.max(0.0, timeoutSeconds) * 1_000_000_000L);
        while (inFlight.get() > 0 && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        if (inFlight.get() > 0) {
            LOGGER.warn("Flush expiró tras {} s con {} mensajes pendientes", timeoutSeconds, inFlight.get());
        }
    }

    private boolean shouldRetry() {
        Reliability reliability = this.config.getReliability();
        return reliability == Reliability.AT_LEAST_ONE || reliability == Reliability.YES;
    }

    protected void publishWithTracking(long seq, Message msg) {
        msg.messageId(seq);
        inFlight.incrementAndGet();
        pendingMessages.put(seq, msg);
        publisher.publish(msg, callback);
    }

    private void startRetryWorker() {
        retryExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "rabbitmq-retry-worker");
            t.setDaemon(true);
            return t;
        });
        retryExecutor.submit(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Message failedMsg = failedMessagesQueue.take();
                    if (publisher != null) {
                        publisher.publish(failedMsg, callback);
                    } else {
                        inFlight.decrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    LOGGER.error("Error reenviando mensaje fallido: {}", e.getMessage(), e);
                    inFlight.decrementAndGet();
                }
            }
        });
    }

    @Override
    public void close() throws Exception {
        if (this.retryExecutor != null) {
            this.retryExecutor.shutdownNow();
        }
        if (this.publisher != null) {
            this.publisher.close();
        }
        if (this.connection != null) {
            this.connection.close();
        }
        if (this.environment != null) {
            this.environment.close();
        }
    }
}
