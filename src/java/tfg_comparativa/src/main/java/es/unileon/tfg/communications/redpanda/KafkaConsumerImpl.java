package es.unileon.tfg.communications.redpanda;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.SslConfigs;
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
            case MULTICAST:
                String groupName = (topicOrGroup != null && !topicOrGroup.isEmpty()) ? topicOrGroup : "default";
                topic = "comms.multicast." + groupName;
                groupId = "benchmark-multicast-" + groupName + "-" + UUID.randomUUID();// le añadimos randomuuid para
                                                                                       // asegurarnos de que todos los
                                                                                       // consumers lo reciban
                break;

            case BROADCAST:
                topic = "comms.broadcast";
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
            props.put("security.protocol", "SSL");
            if (this.config.getCaPath() != null) {
                props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, this.config.getCaPath());
            }
            if (this.config.getCertPath() != null) {
                props.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, this.config.getCertPath());
            }
            if (this.config.getKeyPath() != null) {
                props.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, this.config.getKeyPath());
            }
        }

        // Equivalente a conf.update(self.config.extra_params)
        if (this.config.getExtraParams() != null) {
            props.putAll(this.config.getExtraParams());
        }

        this.consumer = new KafkaConsumer<String, byte[]>(props);
        this.consumer.subscribe(Collections.singletonList(topic));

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

        LOGGER.info("KafkaConsumer iniciado | topología={} | topic='{}' | group_id='{}'",
                topology.name(), topic, groupId);

    }

    private void pollLoop() throws Exception {
        try {
            while (!stopEvent.get()) {
                ConsumerRecords<String, byte[]> records = this.consumer.poll(Duration.ofMillis(500));
                records.forEach(record -> {
                    MessageEnvelope message = MessageEnvelope.unpack(record.value());

                    if (this.config.getReliability() == Reliability.NONE) {
                        this.onMessage.accept(message);
                    } else if (this.config.getReliability() == Reliability.AT_MOST_ONE) {
                        this.syncCommitHandler();
                        this.onMessage.accept(message);
                    } else {
                        this.onMessage.accept(message);
                        this.syncCommitHandler();
                    }

                });

            }

        } catch (Exception e) {
            LOGGER.warn("pollLoop fallido cerrando consumidor");
        } finally {
            this.close();
        }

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
