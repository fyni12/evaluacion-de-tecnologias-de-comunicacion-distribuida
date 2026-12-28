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
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Topology;
import okhttp3.ConnectionSpec;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.WebSocket;
import okhttp3.WebSocketListener;
import okio.ByteString;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.bouncycastle.asn1.pkcs.PrivateKeyInfo;
import org.bouncycastle.openssl.PEMKeyPair;
import org.bouncycastle.openssl.PEMParser;
import org.bouncycastle.openssl.jcajce.JcaPEMKeyConverter;

public class FastApiReceiver extends ReceiverStrategy {
    private static final String BROADCAST_DIRECTION = "broadcast";
    private static final int RETRY_INTERVAL_SECONDS = 5;
    private static final Logger LOGGER = LogManager.getLogger(FastApiReceiver.class);

    private final Object lock = new Object();
    private final Object messageLock = new Object();
    private final List<Subscription> subscriptions = new ArrayList<>();
    private OkHttpClient client;
    private ScheduledExecutorService scheduler;

    public FastApiReceiver(EndpointConfig config, Consumer<MessageEnvelope> onMessage) {
        super(config, onMessage);
    }

    @Override
    protected void doStart(Topology topology, String topicOrGroup) throws Exception {
        synchronized (lock) {
            if (client != null) {
                throw new IllegalStateException("FastApiReceiver ya está iniciado");
            }

            String authToken = config.getAuthToken() != null ? config.getAuthToken().trim() : "";
            if (!authToken.isEmpty() && !config.isUseEncryption()) {
                throw new IllegalArgumentException(
                        "authToken requires useEncryption=true to avoid transmitting bearer tokens in plaintext");
            }

            List<String> names = new ArrayList<>();
            switch (topology) {
                case UNICAST -> names.add(config.getExtraParams()
                        .getOrDefault("unicastName", "receiver-1").toString());
                case MULTICAST -> {
                    if (topicOrGroup == null || topicOrGroup.isEmpty()) {
                        throw new IllegalArgumentException("Se requiere 'topicOrGroup' para MULTICAST");
                    }
                    names.add("multicast." + topicOrGroup);
                }
                case BROADCAST -> names.add(BROADCAST_DIRECTION);
                case PUBSUB -> {
                    if (topicOrGroup == null || topicOrGroup.isEmpty()) {
                        throw new IllegalArgumentException("Se requiere 'topicOrGroup' para PUBSUB");
                    }
                    names.add("topic." + topicOrGroup);
                }
            }
            if (topology != Topology.BROADCAST) {
                names.add(BROADCAST_DIRECTION);
            }

            List<Request> requests = new ArrayList<>();
            for (String name : names) {
                HttpUrl url = new HttpUrl.Builder()
                        .scheme(config.isUseEncryption() ? "https" : "http")
                        .host(config.getHost())
                        .port(config.getPort())
                        .addPathSegment("subscribe")
                        .addPathSegment(name)
                        .build();
                Request.Builder request = new Request.Builder().url(url);
                String token = config.getAuthToken();
                if (token != null && !token.isEmpty()) {
                    request.header("Authorization", "Bearer " + token);
                }
                requests.add(request.build());
            }

            OkHttpClient.Builder builder = new OkHttpClient.Builder()
                    .pingInterval(20, TimeUnit.SECONDS);
            if (config.isUseEncryption()) {
                configureTls(builder);
            }
            client = builder.build();
            scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "FastApiReceiver-reconnect");
                thread.setDaemon(true);
                return thread;
            });
            try {
                for (Request request : requests) {
                    Subscription subscription = new Subscription(request);
                    subscriptions.add(subscription);
                    subscription.connect();
                }
            } catch (RuntimeException e) {
                doClose();
                throw e;
            }
            LOGGER.info("FastApi Receiver started");
        }
    }

    private void configureTls(OkHttpClient.Builder builder) throws Exception {
        TrustManagerFactory trustFactory = TrustManagerFactory.getInstance(
                TrustManagerFactory.getDefaultAlgorithm());
        if (config.getCaPath() == null || config.getCaPath().isBlank()) {
            trustFactory.init((KeyStore) null);
        } else {
            KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
            trustStore.load(null, null);
            List<Certificate> certificates = readCertificates(config.getCaPath());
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

        String certPath = config.getCertPath();
        String keyPath = config.getKeyPath();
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

    @Override
    public void doClose() {
        synchronized (lock) {
            for (Subscription subscription : subscriptions) {
                subscription.active = false;
                if (subscription.socket != null) {
                    subscription.socket.cancel();
                    subscription.socket = null;
                }
            }
            subscriptions.clear();
            if (scheduler != null) {
                scheduler.shutdownNow();
                scheduler = null;
            }
            if (client != null) {
                client.dispatcher().executorService().shutdown();
                client.connectionPool().evictAll();
                client = null;
            }
        }
    }

    private final class Subscription extends WebSocketListener {
        private final Request request;
        private boolean active = true;
        private WebSocket socket;

        private Subscription(Request request) {
            this.request = request;
        }

        private void connect() {
            synchronized (lock) {
                if (active && client != null) {
                    socket = client.newWebSocket(request, this);
                }
            }
        }

        private void reconnect(WebSocket closedSocket) {
            synchronized (lock) {
                if (active && socket == closedSocket && scheduler != null) {
                    socket = null;
                    scheduler.schedule(this::connect, RETRY_INTERVAL_SECONDS, TimeUnit.SECONDS);
                }
            }
        }

        @Override
        public void onOpen(WebSocket webSocket, Response response) {
            LOGGER.info("Socket conectado a {}", request.url());
        }

        @Override
        public void onMessage(WebSocket webSocket, ByteString bytes) {
            synchronized (messageLock) {
                synchronized (lock) {
                    if (!active || socket != webSocket) {
                        return;
                    }
                }
                try {
                    onMessage.accept(MessageEnvelope.unpack(bytes.toByteArray()));
                } catch (RuntimeException e) {
                    synchronized (lock) {
                        active = false;
                    }
                    webSocket.cancel();
                    LOGGER.error("Error procesando mensaje de {}; suscripción detenida", request.url(), e);
                }
            }
        }

        @Override
        public void onClosing(WebSocket webSocket, int code, String reason) {
            webSocket.close(code, reason);
        }

        @Override
        public void onClosed(WebSocket webSocket, int code, String reason) {
            LOGGER.info("Socket desconectado de {}; reintentando en {} segundos",
                    request.url(), RETRY_INTERVAL_SECONDS);
            reconnect(webSocket);
        }

        @Override
        public void onFailure(WebSocket webSocket, Throwable error, Response response) {
            synchronized (lock) {
                if (!active || socket != webSocket) {
                    return;
                }
            }
            LOGGER.warn("Fallo de WebSocket en {}; reintentando en {} segundos",
                    request.url(), RETRY_INTERVAL_SECONDS, error);
            reconnect(webSocket);
        }
    }
}
