package es.unileon.tfg.communications.rabbitmq;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import java.util.Collection;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;

/**
 * Builds an SSLContext from the PEM files in {@link EndpointConfig} (CA, client certificate and
 * PKCS#8 private key), mirroring PosixSslConfigurationContext in the Python client.
 */
final class RabbitMQTlsSupport {

    private RabbitMQTlsSupport() {
    }

    /** Returns null when no CA is configured so the JVM defaults apply (same as Python). */
    static SSLContext buildContext(EndpointConfig config) throws IOException, GeneralSecurityException {
        if (config.getCaPath() == null || config.getCaPath().isBlank()) {
            return null;
        }

        CertificateFactory factory = CertificateFactory.getInstance("X.509");

        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        int i = 0;
        for (Certificate ca : readCertificates(factory, config.getCaPath())) {
            trustStore.setCertificateEntry("ca-" + i++, ca);
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trustStore);

        KeyManagerFactory kmf = null;
        boolean hasCert = config.getCertPath() != null && !config.getCertPath().isBlank();
        boolean hasKey = config.getKeyPath() != null && !config.getKeyPath().isBlank();
        if (hasCert != hasKey) {
            throw new IllegalArgumentException("certPath and keyPath must be configured together for mTLS");
        }
        if (hasCert) {
            Certificate[] chain = readCertificates(factory, config.getCertPath()).toArray(new Certificate[0]);
            PrivateKey key = readPrivateKey(config.getKeyPath(), chain[0].getPublicKey().getAlgorithm());
            KeyStore keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
            keyStore.load(null, null);
            keyStore.setKeyEntry("client", key, new char[0], chain);
            kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(keyStore, new char[0]);
        }

        SSLContext context = SSLContext.getInstance("TLSv1.3");
        context.init(kmf != null ? kmf.getKeyManagers() : null, tmf.getTrustManagers(), null);
        return context;
    }

    @SuppressWarnings("unchecked")
    private static Collection<? extends Certificate> readCertificates(CertificateFactory factory, String path)
            throws IOException, GeneralSecurityException {
        return factory.generateCertificates(new ByteArrayInputStream(Files.readAllBytes(Path.of(path))));
    }

    private static PrivateKey readPrivateKey(String path, String algorithm)
            throws IOException, GeneralSecurityException {
        String pem = Files.readString(Path.of(path), StandardCharsets.UTF_8);
        if (!pem.contains("BEGIN PRIVATE KEY")) {
            throw new IllegalArgumentException("La clave privada debe estar en formato PKCS#8 (BEGIN PRIVATE KEY)");
        }
        String base64 = pem.replaceAll("-----[A-Z ]+-----", "").replaceAll("\\s", "");
        byte[] der = Base64.getDecoder().decode(base64);
        return KeyFactory.getInstance(algorithm).generatePrivate(new PKCS8EncodedKeySpec(der));
    }
}
