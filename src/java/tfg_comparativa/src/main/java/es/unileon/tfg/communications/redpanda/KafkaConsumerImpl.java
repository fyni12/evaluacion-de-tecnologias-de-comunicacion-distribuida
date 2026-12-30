package es.unileon.tfg.communications.redpanda;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Reliability;
import es.unileon.tfg.communications.strategies.enums.Topology;

public class KafkaConsumerImpl extends ReceiverStrategy {

    private static final Logger LOGGER = LogManager.getLogger(KafkaConsumerImpl.class.getName());

    private KafkaConsumer<String, byte[]> consumer;
    private Thread pollThread;

    private AtomicBoolean stopEvent = new AtomicBoolean(false);

    public KafkaConsumerImpl(EndpointConfig config, Consumer<MessageEnvelope> onMessage) {
        super(config, onMessage);
    }

    @Override
    public void doStart(Topology topology, String topicOrGroup) {
        String topic;
        String groupId;

        switch (topology) {
            case UNICAST:
                String unicastName = resolveUnicastName(topicOrGroup);
                topic = KafkaProducerImpl.UNICAST_TOPIC_PREFIX + unicastName;
                groupId = "benchmark-unicast-" + unicastName;
                break;

            case MULTICAST:
                String groupName = (topicOrGroup != null && !topicOrGroup.isEmpty()) ? topicOrGroup : "default";
                topic = KafkaProducerImpl.MULTICAST_TOPIC_PREFIX + groupName;
                groupId = "benchmark-multicast-" + groupName + "-" + UUID.randomUUID();// le añadimos randomuuid para
                                                                                       // asegurarnos de que todos los
                                                                                       // consumers lo reciban
                break;

            case BROADCAST:
                topic = KafkaProducerImpl.BROADCAST_TOPIC;
                groupId = "benchmark-broadcast-" + UUID.randomUUID(); // Group único -> cada nodo recibe todos
                break;

            case PUBSUB:
                if (topicOrGroup == null || topicOrGroup.isEmpty()) {
                    throw new IllegalArgumentException(
                            "Para Topology.PUBSUB debes indicar el nombre del topic en 'topicOrGroup'");
                }
                topic = topicOrGroup;
                Object customGroupId = (this.config.getExtraParams() != null)
                        ? this.config.getExtraParams().get(ConsumerConfig.GROUP_ID_CONFIG)
                        : null;

                groupId = (customGroupId != null)
                        ? customGroupId.toString()
                        : "benchmark-pubsub-" + UUID.randomUUID();
                break;

            default:
                throw new UnsupportedOperationException("Topología no soportada: " + topology);
        }

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, this.config.getHost() + ":" + this.config.getPort());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        int maxBytes = 16 * 1024 * 1024;
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, maxBytes);
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, maxBytes);

        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);

        // Obligatorios en Java (en librdkafka/Python vienen por defecto como bytes)
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());

        // Configuración SSL (Adaptado de librdkafka a Java Kafka Client)
        if (this.config.isUseEncryption()) {
            try {
                KafkaSslSupport.apply(props, this.config);
            } catch (java.io.IOException e) {
                throw new IllegalStateException("No se pudieron leer los ficheros PEM de TLS", e);
            }
        } else {
            KafkaSslSupport.validatePlaintextConfig(this.config);
        }

        // Equivalente a conf.update(self.config.extra_params)
        if (this.config.getExtraParams() != null) {
            this.config.getExtraParams().forEach((k, v) -> {
                if (!KafkaSslSupport.EXTRA_SASL_USERNAME.equals(k)
                        && !KafkaSslSupport.EXTRA_SASL_PASSWORD.equals(k)
                        && !KafkaSslSupport.EXTRA_SASL_MECHANISM.equals(k)
                        && !KafkaProducerImpl.EXTRA_UNICAST_NAME.equals(k)) {
                    props.put(k, v);
                }
            });
        }

        List<String> topics = new ArrayList<>();
        topics.add(topic);
        if (topology != Topology.BROADCAST && !KafkaProducerImpl.BROADCAST_TOPIC.equals(topic)) {
            topics.add(KafkaProducerImpl.BROADCAST_TOPIC);
        }

        this.consumer = new KafkaConsumer<String, byte[]>(props);
        this.consumer.subscribe(topics);

        this.stopEvent.set(false);
        this.pollThread = new Thread(() -> {
            try {
                pollLoop();
            } catch (Exception e) {
                LOGGER.warn("fallo el loop");
            }
        }, "kafka-poll-thread");
        this.pollThread.setDaemon(true); // Hilo demonio igual que daemon=True en Python
        this.pollThread.start();

        LOGGER.info("KafkaConsumer started | topology={} | topics={} | group_id='{}'",
                topology.name(), topics, groupId);

    }

    private String resolveUnicastName(String topicOrGroup) {
        if (topicOrGroup != null && !topicOrGroup.isBlank()) {
            return topicOrGroup.trim();
        }
        if (this.config.getExtraParams() != null) {
            Object rawUnicastName = this.config.getExtraParams().get(KafkaProducerImpl.EXTRA_UNICAST_NAME);
            if (rawUnicastName != null && !rawUnicastName.toString().isBlank()) {
                return rawUnicastName.toString().trim();
            }
        }
        return KafkaProducerImpl.DEFAULT_UNICAST_NAME;
    }

    private void pollLoop() {
        try {
            while (!stopEvent.get()) {
                ConsumerRecords<String, byte[]> records = this.consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, byte[]> record : records) {
                    try {
                        handleRecord(record);
                    } catch (Exception e) {
                        LOGGER.warn("Error procesando mensaje ({}): {}", this.config.getReliability(), e.toString());
                    }
                }
            }
        } catch (Exception e) {
            if (!stopEvent.get()) {
                LOGGER.warn("pollLoop fallido: {}", e.toString());
            }
        }
    }

    private void handleRecord(ConsumerRecord<String, byte[]> record) {
        MessageEnvelope message = MessageEnvelope.unpack(record.value());

        if (isExpired(record, message)) {
            LOGGER.debug("mensaje descartado por TTL (seq={})", message.seqId());
            if (this.config.getReliability() != Reliability.NONE) {
                this.syncCommitHandler();
            }
            return;
        }

        Reliability reliability = this.config.getReliability();
        if (reliability == Reliability.NONE) {
            this.onMessage.accept(message);
        } else if (reliability == Reliability.AT_LEAST_ONE) {
            this.onMessage.accept(message);
            this.syncCommitHandler();
        } else {
            // AT_MOST_ONE and YES: commit before processing
            this.syncCommitHandler();
            this.onMessage.accept(message);
        }
    }

    private boolean isExpired(ConsumerRecord<String, byte[]> record, MessageEnvelope message) {
        Header header = record.headers().lastHeader(KafkaProducerImpl.TTL_HEADER);
        if (header == null) {
            return false;
        }
        long ttlMs = Long.parseLong(new String(header.value(), StandardCharsets.UTF_8));
        java.time.Instant now = java.time.Instant.now();
        long nowNs = now.getEpochSecond() * 1_000_000_000L + now.getNano();
        return (nowNs - message.timestampNs()) / 1_000_000L > ttlMs;
    }

    private boolean syncCommitHandler() {
        try {
            this.consumer.commitSync();
            return true;

        } catch (Exception e) {
            LOGGER.warn("commit sincrono ha fallado");
            return false;
        }
    }

    @Override
    public void doClose() throws Exception {
        stopEvent.set(true);
        if (pollThread != null && pollThread.isAlive()) {
            pollThread.join(3000);
        }
        if (this.consumer != null) {
            this.consumer.close();
            this.consumer = null;
        }
    }

}
