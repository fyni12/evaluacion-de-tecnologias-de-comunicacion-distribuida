package es.unileon.tfg.communications.redpanda;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SslConfigs;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;

/**
 * Maps the PEM-based TLS settings of {@link EndpointConfig} to kafka-clients properties,
 * equivalent to librdkafka's ssl.ca.location / ssl.certificate.location / ssl.key.location.
 */
final class KafkaSslSupport {

    private KafkaSslSupport() {
    }

    static void apply(Properties props, EndpointConfig config) throws IOException {
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");

        if (isSet(config.getCaPath())) {
            props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PEM");
            props.put(SslConfigs.SSL_TRUSTSTORE_CERTIFICATES_CONFIG, readPem(config.getCaPath()));
        }

        boolean hasCert = isSet(config.getCertPath());
        boolean hasKey = isSet(config.getKeyPath());
        if (hasCert != hasKey) {
            throw new IllegalArgumentException("certPath y keyPath deben configurarse juntos para mTLS");
        }
        if (hasCert) {
            props.put(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, "PEM");
            props.put(SslConfigs.SSL_KEYSTORE_CERTIFICATE_CHAIN_CONFIG, readPem(config.getCertPath()));
            props.put(SslConfigs.SSL_KEYSTORE_KEY_CONFIG, readPem(config.getKeyPath()));
        }
    }

    private static boolean isSet(String value) {
        return value != null && !value.isBlank();
    }

    private static String readPem(String path) throws IOException {
        return Files.readString(Path.of(path), StandardCharsets.UTF_8);
    }
}
