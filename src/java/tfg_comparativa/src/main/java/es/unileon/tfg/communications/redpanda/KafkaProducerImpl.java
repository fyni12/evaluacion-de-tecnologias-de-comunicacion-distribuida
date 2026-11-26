package es.unileon.tfg.communications.redpanda;

import java.net.InetAddress;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Capability;
import es.unileon.tfg.communications.strategies.enums.Reliability;

public class KafkaProducerImpl extends SenderStrategy {

    private static final Logger LOGGER = LogManager.getLogger(KafkaProducerImpl.class.getName());
    private final String broadcastTopic = "comms.broadcast";
    private final String multicastTopic = "comms.multicast.";

    private KafkaProducer<String, byte[]> producer;

    private Callback callback = new Callback() {
        public void onCompletion(RecordMetadata metadata, Exception e) {
            if (e != null) {
                // TODO AÑADIR MARCA DE PERDIDA DE MENSAJE
                LOGGER.warn(String.format("mensaje perdido topic %s| paritition %s \nerror: %s", metadata.topic(),
                        metadata.partition(), e));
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
                Capability.BROADCAST,
                Capability.PUBSUB,
                Capability.STREAMING,
                Capability.PERSISTENCE,
                Capability.NATIVE_ENCRYPTION,
                Capability.QOS_TTL);
    }

    @Override
    public double start() throws Exception {

        LOGGER.info("starting producer");
        double start_ns = System.nanoTime();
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
            config.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");
            if (!this.config.getCaPath().isBlank())
                config.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, this.config.getCaPath());
            if (!this.config.getCertPath().isBlank())
                config.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, this.config.getCertPath());
            if (!this.config.getKeyPath().isBlank())
                config.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, this.config.getKeyPath());
        }

        config.putAll(this.config.getExtraParams());

        this.producer = new KafkaProducer<String, byte[]>(config);
        this.producer.partitionsFor("__consumer_offsets");

        double duration_ns = System.nanoTime() - start_ns;
        LOGGER.info("producer de Kafka inicializado");
        return duration_ns / 1_000_000.0; // tiempo real en ms

    }

    @Override
    public void sendUnicast(byte[] payload, int priority) throws Exception {
        throw new UnsupportedOperationException("Unimplemented method 'sendUnicast'");
    }

    @Override
    public void sendMulticast(byte[] payload, String group, int priority) throws Exception {
        this.sendToTopic(payload, this.multicastTopic + group, priority);
    }

    @Override
    public void sendBroadcast(byte[] payload, int priority) throws Exception {
        this.sendToTopic(payload, broadcastTopic, priority);
    }

    @Override
    public void sendTopic(byte[] payload, String topic, int priority) throws Exception {
        this.sendToTopic(payload, topic, priority);

    }

    private void sendToTopic(byte[] payload, String topic, int priority) throws Exception {
        if (this.producer == null)
            throw new IllegalArgumentException("el producer no esta inicializado, llama a start() ");

        byte[] packet = this.wrap(payload, priority);
        final ProducerRecord<String, byte[]> record = new ProducerRecord<String, byte[]>(topic, packet);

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
        this.flush(5);
        this.producer = null;
    }

}