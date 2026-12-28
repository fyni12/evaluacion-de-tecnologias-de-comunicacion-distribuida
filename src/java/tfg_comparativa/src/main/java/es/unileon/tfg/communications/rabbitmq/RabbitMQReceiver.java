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

        String user = this.config.getExtraParams().getOrDefault("rabbitMQUser", "guest").toString();
        String scheme = this.config.isUseEncryption() ? "amqps" : "amqp";
        String password = this.config.getExtraParams().getOrDefault("rabbitMQPassword", "guest").toString();
        boolean isEncrypted = this.config.isUseEncryption();

        String uri = String.format("%s://%s:%s@%s:%d", scheme, user, password,
                this.config.getHost(), this.config.getPort());

        ConnectionBuilder builder = environment.connectionBuilder().uri(uri);

        builder.recovery()
                .activated(true)
                .topology(true)
                .backOffDelayPolicy(BackOffDelayPolicy.fixed(Duration.ofSeconds(10)));

        if (isEncrypted) {
            boolean verifyHost = Boolean.parseBoolean(
                    this.config.getExtraParams().getOrDefault("rabbitMQVerifyHost", "true").toString());

            var tls = builder.tls().hostnameVerification(verifyHost);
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
