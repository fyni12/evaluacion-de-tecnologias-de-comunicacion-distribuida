package es.unileon.tfg.communications.redpanda;

import java.net.InetAddress;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Capability;
import es.unileon.tfg.communications.strategies.enums.Reliability;

public class KafkaProducerImpl extends SenderStrategy {

    static final String BROADCAST_TOPIC = "comms.broadcast";
    static final String MULTICAST_TOPIC_PREFIX = "comms.multicast.";
    static final String UNICAST_TOPIC_PREFIX = "comms.unicast.";
    static final String EXTRA_UNICAST_NAME = "unicastName";
    static final String DEFAULT_UNICAST_NAME = "receiver-1";
    // Kafka has no per-message TTL: the TTL travels in a header and the consumer drops expired records.
    static final String TTL_HEADER = "ttl-ms";

    private KafkaProducer<String, byte[]> producer;

    private Callback callback = new Callback() {
        public void onCompletion(RecordMetadata metadata, Exception e) {
            if (e != null) {
                // TODO AÑADIR MARCA DE PERDIDA DE MENSAJE
                LOGGER.warn("mensaje perdido (metadata topic: {}) error: {}",
                        metadata != null ? metadata.topic() : "desconocido", e.toString());
            } else {
                LOGGER.debug(String.format("mensaje entregado al topic %s", metadata.topic()));
            }
        }
    };

    public KafkaProducerImpl(EndpointConfig config) {
        super(config);

    }

    @Override
    public Set<Capability> getCapabilities() {
        return Set.of(
                Capability.UNICAST,
                Capability.BROADCAST,
                Capability.MULTICAST,
                Capability.PUBSUB,
                Capability.STREAMING,
                Capability.PERSISTENCE,
                Capability.NATIVE_ENCRYPTION,
                Capability.QOS_TTL);
    }

    @Override
    protected void doStart() throws Exception {

        LOGGER.info("starting kafka producer");
        Properties config = new Properties();

        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                String.format("%s:%s", this.config.getHost(), this.config.getPort()));
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.CLIENT_ID_CONFIG, InetAddress.getLocalHost().getHostName());
        config.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 16 * 1024 * 1024);
        config.put(ProducerConfig.ACKS_CONFIG, (this.config.getReliability() != Reliability.NONE) ? "all" : "0");
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);

        if (this.config.isUseEncryption()) {
            KafkaSslSupport.apply(config, this.config);
        } else {
            KafkaSslSupport.validatePlaintextConfig(this.config);
        }

        if (this.config.getExtraParams() != null) {
            this.config.getExtraParams().forEach((k, v) -> {
                if (!KafkaSslSupport.EXTRA_SASL_USERNAME.equals(k)
                        && !KafkaSslSupport.EXTRA_SASL_PASSWORD.equals(k)
                        && !KafkaSslSupport.EXTRA_SASL_MECHANISM.equals(k)
                        && !EXTRA_UNICAST_NAME.equals(k)) {
                    config.put(k, v);
                }
            });
        }

        this.producer = new KafkaProducer<String, byte[]>(config);
        this.producer.partitionsFor("__consumer_offsets");

        LOGGER.info("producer de Kafka inicializado");

    }

    @Override
    protected void doSendUnicast(MessageEnvelope envelope) throws Exception {
        Object rawUnicastName = (this.config.getExtraParams() != null)
                ? this.config.getExtraParams().get(EXTRA_UNICAST_NAME)
                : null;
        String unicastName = (rawUnicastName != null && !rawUnicastName.toString().isBlank())
                ? rawUnicastName.toString().trim()
                : DEFAULT_UNICAST_NAME;
        this.sendToTopic(envelope, UNICAST_TOPIC_PREFIX + unicastName);
    }

    @Override
    protected void doSendMulticast(MessageEnvelope envelope, String group) throws Exception {
        this.sendToTopic(envelope, MULTICAST_TOPIC_PREFIX + group);
    }

    @Override
    protected void doSendBroadcast(MessageEnvelope envelope) throws Exception {
        this.sendToTopic(envelope, BROADCAST_TOPIC);
    }

    @Override
    protected void doSendTopic(MessageEnvelope envelope, String topic) throws Exception {
        this.sendToTopic(envelope, topic);

    }

    private void sendToTopic(MessageEnvelope envelope, String topic) throws Exception {
        if (this.producer == null)
            throw new IllegalArgumentException("el producer no esta inicializado, llama a start() ");

        byte[] packet = envelope.pack();
        final ProducerRecord<String, byte[]> record = new ProducerRecord<String, byte[]>(topic, packet);
        Integer ttlMs = this.config.getDefaultTtlMs();
        if (ttlMs != null && ttlMs > 0) {
            record.headers().add(TTL_HEADER, Long.toString(ttlMs).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }

        try {
            this.producer.send(record, this.callback);
        } catch (Exception e) {
            LOGGER.warn("cola llena, esperando y reenviando");
            this.flush(.1);
            this.producer.send(record, this.callback);
        }
    }

    @Override
    public void flush(double timeoutSeconds) throws Exception {
        long timeoutMillis = (long) (timeoutSeconds * 1000);

        try {
            CompletableFuture.runAsync(() -> this.producer.flush())
                    .get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            LOGGER.warn("El flush excedió el tiempo límite de {} segundos", timeoutSeconds);
        }
    }

    @Override
    public void close() throws Exception {
        if (this.producer == null) {
            return;
        }
        this.flush(5);
        this.producer.close(java.time.Duration.ofSeconds(5));
        this.producer = null;
    }

}