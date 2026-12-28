package es.unileon.tfg.communications.redpanda;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;

/**
 * Maps the PEM-based TLS and optional SASL/SCRAM settings of {@link EndpointConfig} to
 * kafka-clients properties, mirroring librdkafka in the Python implementation.
 */
final class KafkaSslSupport {

    static final String EXTRA_SASL_USERNAME = "saslUsername";
    static final String EXTRA_SASL_PASSWORD = "saslPassword";
    static final String EXTRA_SASL_MECHANISM = "saslMechanism";

    private KafkaSslSupport() {
    }

    static void apply(Properties props, EndpointConfig config) throws IOException {
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");
        props.put(SslConfigs.SSL_ENABLED_PROTOCOLS_CONFIG, "TLSv1.3,TLSv1.2");
        props.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "https");

        if (isSet(config.getCaPath())) {
            props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PEM");
            props.put(SslConfigs.SSL_TRUSTSTORE_CERTIFICATES_CONFIG, readPem(config.getCaPath()));
        }

        boolean hasCert = isSet(config.getCertPath());
        boolean hasKey = isSet(config.getKeyPath());
        if (hasCert != hasKey) {
            throw new IllegalArgumentException("certPath and keyPath must be configured together for mTLS");
        }
        if (hasCert) {
            props.put(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, "PEM");
            props.put(SslConfigs.SSL_KEYSTORE_CERTIFICATE_CHAIN_CONFIG, readPem(config.getCertPath()));
            props.put(SslConfigs.SSL_KEYSTORE_KEY_CONFIG, readPem(config.getKeyPath()));
        }

        Map<String, Object> extra = config.getExtraParams();
        if (extra != null) {
            String saslUser = asTrimmedString(extra.get(EXTRA_SASL_USERNAME));
            String saslPass = asTrimmedString(extra.get(EXTRA_SASL_PASSWORD));
            if (isSet(saslUser) != isSet(saslPass)) {
                throw new IllegalArgumentException("saslUsername and saslPassword must be configured together");
            }
            if (isSet(saslUser)) {
                String mechanism = asTrimmedString(extra.get(EXTRA_SASL_MECHANISM));
                if (!isSet(mechanism)) {
                    mechanism = "SCRAM-SHA-256";
                }
                props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
                props.put(SaslConfigs.SASL_MECHANISM, mechanism);
                String loginModule = mechanism.startsWith("SCRAM")
                        ? "org.apache.kafka.common.security.scram.ScramLoginModule"
                        : "org.apache.kafka.common.security.plain.PlainLoginModule";
                props.put(SaslConfigs.SASL_JAAS_CONFIG,
                        String.format("%s required username=\"%s\" password=\"%s\";",
                                loginModule, escapeJaas(saslUser), escapeJaas(saslPass)));
            }
        }
    }

    static void validatePlaintextConfig(EndpointConfig config) {
        Map<String, Object> extra = config.getExtraParams();
        if (extra != null && (isSet(asTrimmedString(extra.get(EXTRA_SASL_USERNAME)))
                || isSet(asTrimmedString(extra.get(EXTRA_SASL_PASSWORD))))) {
            throw new IllegalArgumentException(
                    "SASL credentials require useEncryption=true to avoid transmitting secrets in plaintext");
        }
    }

    private static boolean isSet(String value) {
        return value != null && !value.isBlank();
    }

    private static String asTrimmedString(Object value) {
        return value == null ? null : value.toString().trim();
    }

    private static String escapeJaas(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static String readPem(String path) throws IOException {
        return Files.readString(Path.of(path), StandardCharsets.UTF_8);
    }
}
