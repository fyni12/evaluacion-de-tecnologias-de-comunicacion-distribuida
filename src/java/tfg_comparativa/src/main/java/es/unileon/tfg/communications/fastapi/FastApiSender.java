package es.unileon.tfg.communications.fastapi;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Capability;
import okhttp3.ConnectionSpec;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.bouncycastle.asn1.pkcs.PrivateKeyInfo;
import org.bouncycastle.openssl.PEMKeyPair;
import org.bouncycastle.openssl.PEMParser;
import org.bouncycastle.openssl.jcajce.JcaPEMKeyConverter;

public class FastApiSender extends SenderStrategy {

    private final String BROADCAST_DIRECTION = "broadcast";
    private static final String TOPIC_PREFIX = "topic.";
    private final int RETRY_INTERVAL_SECONDS = 5;
    private OkHttpClient client;

    public FastApiSender(EndpointConfig config) {
        super(config);
    }

    @Override
    public Set<Capability> getCapabilities() {
        return Set.of(Capability.UNICAST,
                Capability.MULTICAST,
                Capability.BROADCAST,
                Capability.PUBSUB,
                Capability.STREAMING,
                Capability.NATIVE_ENCRYPTION);
    }

    @Override
    protected void doStart() throws Exception {
        if (client != null) {
            throw new IllegalStateException("FastApiSender ya está iniciado");
        }

        String token = config.getAuthToken() != null ? config.getAuthToken().trim() : "";
        if (!token.isEmpty() && !config.isUseEncryption()) {
            throw new IllegalArgumentException(
                    "authToken requires useEncryption=true to avoid transmitting bearer tokens in plaintext");
        }

        LOGGER.info("Starting OkHttp sender ...");

        OkHttpClient.Builder builder = new OkHttpClient.Builder()
                .callTimeout(RETRY_INTERVAL_SECONDS, TimeUnit.SECONDS);
        if (config.isUseEncryption()) {
            configureTls(builder);
        }
        OkHttpClient newClient = builder.build();
        HttpUrl url = new HttpUrl.Builder()
                .scheme(config.isUseEncryption() ? "https" : "http")
                .host(config.getHost())
                .port(config.getPort())
                .addPathSegment("openapi.json")
                .build();
        Request request = new Request.Builder().url(url).get().build();

        // Same policy as the Python sender: retry transport errors indefinitely, fail on HTTP errors.
        boolean connected = false;
        try {
            while (!connected) {
                try (Response response = newClient.newCall(request).execute()) {
                    if (!response.isSuccessful()) {
                        throw new IllegalStateException("Error HTTP al conectar con FastAPI: " + response.code());
                    }
                    connected = true;
                } catch (IOException e) {
                    LOGGER.warn("Could not connect to FastAPI ({}); retrying in {} seconds",
                            e.getMessage(), RETRY_INTERVAL_SECONDS);
                    Thread.sleep(TimeUnit.SECONDS.toMillis(RETRY_INTERVAL_SECONDS));
                }
            }
            this.client = newClient;
        } finally {
            if (!connected) {
                shutdownClient(newClient);
            }
        }

        LOGGER.info("OkHttp sender started");
    }

    private void configureTls(OkHttpClient.Builder builder) throws Exception {
        TrustManagerFactory trustFactory = TrustManagerFactory.getInstance(
                TrustManagerFactory.getDefaultAlgorithm());
        if (this.config.getCaPath() == null || this.config.getCaPath().isBlank()) {
            trustFactory.init((KeyStore) null);
        } else {
            KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
            trustStore.load(null, null);
            List<Certificate> certificates = readCertificates(this.config.getCaPath());
            for (int i = 0; i < certificates.size(); i++) {
                trustStore.setCertificateEntry("ca-" + i, certificates.get(i));
            }
            trustFactory.init(trustStore);
        }

        X509TrustManager trustManager = null;
        for (TrustManager manager : trustFactory.getTrustManagers()) {
            if (manager instanceof X509TrustManager x509) {
                trustManager = x509;
                break;
            }
        }
        if (trustManager == null) {
            throw new IllegalStateException("No se encontró un gestor de confianza X509");
        }

        String certPath = this.config.getCertPath();
        String keyPath = this.config.getKeyPath();
        boolean hasCert = certPath != null && !certPath.isBlank();
        boolean hasKey = keyPath != null && !keyPath.isBlank();
        if (hasCert != hasKey) {
            throw new IllegalArgumentException("certPath y keyPath deben configurarse juntos para mTLS");
        }

        KeyManager[] keyManagers = null;
        if (hasCert) {
            List<Certificate> chain = readCertificates(certPath);
            PrivateKey key = readPrivateKey(keyPath);
            KeyStore keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
            keyStore.load(null, null);
            char[] password = new char[0];
            keyStore.setKeyEntry("client", key, password, chain.toArray(new Certificate[0]));
            KeyManagerFactory keyFactory = KeyManagerFactory.getInstance(
                    KeyManagerFactory.getDefaultAlgorithm());
            keyFactory.init(keyStore, password);
            keyManagers = keyFactory.getKeyManagers();
        }

        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keyManagers, new TrustManager[] { trustManager }, null);
        builder.sslSocketFactory(context.getSocketFactory(), trustManager)
                .connectionSpecs(List.of(ConnectionSpec.MODERN_TLS));
    }

    private static List<Certificate> readCertificates(String path) throws Exception {
        try (InputStream input = Files.newInputStream(Path.of(path))) {
            List<Certificate> certificates = new ArrayList<>(
                    CertificateFactory.getInstance("X.509").generateCertificates(input));
            if (certificates.isEmpty()) {
                throw new IllegalArgumentException("No se encontraron certificados en " + path);
            }
            return certificates;
        }
    }

    private static PrivateKey readPrivateKey(String path) throws IOException {
        try (Reader reader = Files.newBufferedReader(Path.of(path));
                PEMParser parser = new PEMParser(reader)) {
            Object object = parser.readObject();
            JcaPEMKeyConverter converter = new JcaPEMKeyConverter();
            if (object instanceof PEMKeyPair pair) {
                return converter.getKeyPair(pair).getPrivate();
            }
            if (object instanceof PrivateKeyInfo keyInfo) {
                return converter.getPrivateKey(keyInfo);
            }
            throw new IOException("Clave privada PEM no soportada o cifrada: " + path);
        }
    }

    private void post(String receiverDirection, MessageEnvelope envelope)
            throws IOException, InterruptedException {
        if (client == null) {
            throw new IllegalStateException("FastApiSender no está iniciado");
        }

        byte[] message = envelope.pack();
        HttpUrl destination = new HttpUrl.Builder()
                .scheme(config.isUseEncryption() ? "https" : "http")
                .host(config.getHost())
                .port(config.getPort())
                .addPathSegment("send")
                .addPathSegment(receiverDirection)
                .build();
        Request.Builder requestBuilder = new Request.Builder()
                .url(destination)
                .post(RequestBody.create(message));
        String authToken = config.getAuthToken();
        if (authToken != null && !authToken.isBlank()) {
            requestBuilder.header("Authorization", "Bearer " + authToken);
        }
        Request request = requestBuilder.build();

        while (true) {
            OkHttpClient currentClient = client;
            if (currentClient == null) {
                throw new IllegalStateException("FastApiSender no está iniciado");
            }

            Response response;
            try {
                response = currentClient.newCall(request).execute();
            } catch (IOException e) {
                LOGGER.warn("Fallo de transporte enviando a {}; reintentando en {} segundos",
                        receiverDirection, RETRY_INTERVAL_SECONDS, e);
                TimeUnit.SECONDS.sleep(RETRY_INTERVAL_SECONDS);
                continue;
            }

            try (response) {
                if (!response.isSuccessful()) {
                    throw new IOException("Error HTTP al enviar a " + receiverDirection + ": " + response.code());
                }
                return;
            }
        }
    }

    @Override
    protected void doSendUnicast(MessageEnvelope envelope) throws Exception {
        String unicastName = this.config.getExtraParams().getOrDefault("unicastName", "receiver-1").toString();
        this.post(unicastName, envelope);
    }

    @Override
    protected void doSendMulticast(MessageEnvelope envelope, String group) throws Exception {
        this.post(String.format("multicast.%s", group), envelope);
    }

    @Override
    protected void doSendBroadcast(MessageEnvelope envelope) throws Exception {
        this.post(BROADCAST_DIRECTION, envelope);
    }

    @Override
    protected void doSendTopic(MessageEnvelope envelope, String topic) throws Exception {
        this.post(TOPIC_PREFIX + topic, envelope);
    }

    @Override
    public void flush(double timeoutSeconds) throws Exception {
        // HTTP calls are synchronous: each send waits for the server response, so nothing is buffered.
    }

    private static void shutdownClient(OkHttpClient client) {
        client.connectionPool().evictAll();
        client.dispatcher().executorService().shutdown();
    }

    @Override
    public void close() throws Exception {
        if (client != null) {
            flush(0);
            shutdownClient(client);
            client = null;
        }
    }

}
