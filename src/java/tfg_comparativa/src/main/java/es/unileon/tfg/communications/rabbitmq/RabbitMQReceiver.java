package es.unileon.tfg.communications.rabbitmq;

import java.time.Duration;

import com.rabbitmq.client.amqp.BackOffDelayPolicy;
import com.rabbitmq.client.amqp.Connection;
import com.rabbitmq.client.amqp.ConnectionBuilder;
import com.rabbitmq.client.amqp.Consumer;
import com.rabbitmq.client.amqp.Consumer.Context;
import com.rabbitmq.client.amqp.Environment;
import com.rabbitmq.client.amqp.Management;
import com.rabbitmq.client.amqp.Management.BindingSpecification;
import com.rabbitmq.client.amqp.Management.QueueInfo;
import com.rabbitmq.client.amqp.Message;
import com.rabbitmq.client.amqp.impl.AmqpEnvironmentBuilder;

import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Topology;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class RabbitMQReceiver extends ReceiverStrategy {
    private final String EXCHANGE_NAME = "PUBSUB_EXCHANGE";
    private static final int MAX_PRIORITY = 255;
    private Environment environment;
    private Connection connection;
    private Consumer consumer;
    private Logger LOGGER = LogManager.getLogger(RabbitMQReceiver.class.getName());

    public RabbitMQReceiver(EndpointConfig config, java.util.function.Consumer<MessageEnvelope> onMessage) {
        super(config, onMessage);

    }

    @Override
    protected void doStart(Topology topology, String topicOrGroup) throws Exception {
        LOGGER.info("starting Rabbitmq receiver...");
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
            uri = String.format("%s://%s:%s@%s:%d", scheme, user, password,
                    this.config.getHost(), this.config.getPort());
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
            QueueInfo queueinfo = management.queue("").autoDelete(true).exclusive(true)
                    .classic().maxPriority(MAX_PRIORITY).queue().declare();

            this.bindQueue(topology, topicOrGroup, EXCHANGE_NAME, queueinfo.name(), management);
            if (topology != Topology.BROADCAST)
                this.bindQueue(Topology.BROADCAST, topicOrGroup, EXCHANGE_NAME, queueinfo.name(), management);

            this.consumer = connection.consumerBuilder().queue(queueinfo.name()).messageHandler(this::messageHandler)
                    .build();
        }

        LOGGER.info("Rabbitmq receiver started");
    }

    private void messageHandler(Context ctx, Message message) {

        try {
            byte[] body = message.body();
            MessageEnvelope envelope = MessageEnvelope.unpack(body);
            if (this.onMessage != null) {
                this.onMessage.accept(envelope);
            }

            ctx.accept();
        } catch (IllegalArgumentException e) {
            LOGGER.warn("Mensaje con formato inválido, descartando: {}", e.getMessage());
            ctx.discard();
        } catch (Exception e) {
            LOGGER.error("Error procesando el mensaje: {}", e.getMessage(), e);
            ctx.discard();
        }

    }

    private void bindQueue(Topology topology, String topicOrGroup, String exchangeName, String queueName,
            Management management) {

        if (topology == null)
            throw new IllegalArgumentException("Topology cant be null");
        BindingSpecification bind = management.binding().destinationQueue(queueName).sourceExchange(exchangeName);

        switch (topology) {
            case Topology.UNICAST:
                bind.key((topicOrGroup == null) ? "receiver-1" : topicOrGroup);
                break;
            case Topology.MULTICAST:
                bind.key("multicast."
                        + (topicOrGroup == null ? "#" : topicOrGroup));
                break;
            case Topology.BROADCAST:
                bind.key("broadcast.#");
                break;
            case Topology.PUBSUB:
                bind.key("topic."
                        + (topicOrGroup == null ? "#" : topicOrGroup));
                break;
            default:
                return;
        }

        bind.bind();

    }

    @Override
    public void doClose() throws Exception {
        if (this.consumer != null)
            consumer.close();
        if (this.connection != null)
            this.connection.close();
        if (this.environment != null)
            this.environment.close();
    }

}
