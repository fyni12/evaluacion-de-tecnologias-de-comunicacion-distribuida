package es.unileon.tfg.communications.grpc;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.grpc.GrpcTestServiceGrpc.GrpcTestServiceBlockingStub;
import es.unileon.tfg.communications.grpc.Test.Subscription;
import es.unileon.tfg.communications.grpc.Test.VarPackageEnvelope;
import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Topology;
import io.grpc.ChannelCredentials;
import io.grpc.Context;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsChannelCredentials;
import io.grpc.stub.MetadataUtils;

public class GRPCReceiver extends ReceiverStrategy {

    private static final String BROADCAST_DIRECTION = "broadcast";
    private static final int RETRY_INTERVAL_SECONDS = 5;
    private static final int MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024;
    private static final Metadata.Key<String> AUTHORIZATION_KEY =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    private static final Logger LOGGER = LogManager.getLogger(GRPCReceiver.class);

    private final Object lock = new Object();

    private ManagedChannel channel;
    private GrpcTestServiceBlockingStub blockingStub;
    private Context.CancellableContext activeContext;
    private Thread listenerThread;
    private volatile boolean active;

    public GRPCReceiver(EndpointConfig config, Consumer<MessageEnvelope> onMessage) {
        super(config, onMessage);
    }

    @Override
    protected void doStart(Topology topology, String topicOrGroup) throws Exception {
        synchronized (lock) {
            if (channel != null) {
                throw new IllegalStateException("GRPCReceiver ya está iniciado");
            }

            String token = config.getAuthToken() != null ? config.getAuthToken().trim() : "";
            if (!token.isEmpty() && !config.isUseEncryption()) {
                throw new IllegalArgumentException(
                        "authToken requires useEncryption=true to avoid transmitting bearer tokens in plaintext");
            }

            List<String> topics = buildTopics(topology, topicOrGroup);
            Subscription subscription = Subscription.newBuilder()
                    .addAllTopics(topics)
                    .build();

            ChannelCredentials credentials = buildChannelCredentials();
            ManagedChannelBuilder<?> channelBuilder = Grpc
                    .newChannelBuilderForAddress(config.getHost(), config.getPort(), credentials)
                    .maxInboundMessageSize(MAX_MESSAGE_SIZE_BYTES)
                    .keepAliveTime(20, TimeUnit.SECONDS)
                    .keepAliveTimeout(10, TimeUnit.SECONDS)
                    .keepAliveWithoutCalls(true)
                    .enableRetry()
                    .defaultServiceConfig(buildRetryServiceConfig());

            this.channel = channelBuilder.build();

            GrpcTestServiceBlockingStub stub = GrpcTestServiceGrpc.newBlockingStub(this.channel);
            if (!token.isEmpty()) {
                Metadata headers = new Metadata();
                headers.put(AUTHORIZATION_KEY, "Bearer " + token);
                stub = stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
            }
            this.blockingStub = stub;

            this.active = true;
            this.listenerThread = new Thread(
                    () -> listenLoop(subscription),
                    "GRPCReceiver-listener"
            );
            this.listenerThread.setDaemon(true);
            this.listenerThread.start();
            LOGGER.info("gRPC Receiver started (topics: {})", topics);
        }
    }

    private List<String> buildTopics(Topology topology, String topicOrGroup) {
        List<String> topics = new ArrayList<>();
        switch (topology) {
            case UNICAST -> topics.add(config.getExtraParams()
                    .getOrDefault("unicastName", "receiver-1").toString());
            case MULTICAST -> {
                if (topicOrGroup == null || topicOrGroup.isBlank()) {
                    throw new IllegalArgumentException("Se requiere 'topicOrGroup' para MULTICAST");
                }
                topics.add("multicast." + topicOrGroup);
            }
            case BROADCAST -> topics.add(BROADCAST_DIRECTION);
            case PUBSUB -> {
                if (topicOrGroup == null || topicOrGroup.isBlank()) {
                    throw new IllegalArgumentException("Se requiere 'topicOrGroup' para PUBSUB");
                }
                topics.add("topic." + topicOrGroup);
            }
        }
        if (topology != Topology.BROADCAST) {
            topics.add(BROADCAST_DIRECTION);
        }
        return topics;
    }

    private ChannelCredentials buildChannelCredentials() throws IOException {
        if (!config.isUseEncryption()) {
            return InsecureChannelCredentials.create();
        }

        TlsChannelCredentials.Builder tlsBuilder = TlsChannelCredentials.newBuilder();
        if (config.getCaPath() != null && !config.getCaPath().isBlank()) {
            tlsBuilder.trustManager(new File(config.getCaPath()));
        }

        boolean hasCert = config.getCertPath() != null && !config.getCertPath().isBlank();
        boolean hasKey = config.getKeyPath() != null && !config.getKeyPath().isBlank();
        if (hasCert != hasKey) {
            throw new IllegalArgumentException("certPath y keyPath deben configurarse juntos para mTLS");
        }
        if (hasCert) {
            tlsBuilder.keyManager(new File(config.getCertPath()), new File(config.getKeyPath()));
        }
        return tlsBuilder.build();
    }

    private static Map<String, Object> buildRetryServiceConfig() {
        Map<String, Object> retryPolicy = Map.of(
                "maxAttempts", 5.0,
                "initialBackoff", RETRY_INTERVAL_SECONDS + "s",
                "maxBackoff", RETRY_INTERVAL_SECONDS + "s",
                "backoffMultiplier", 1.0,
                "retryableStatusCodes", List.of("UNAVAILABLE")
        );
        Map<String, Object> methodConfig = Map.of(
                "name", List.of(Map.of("service", "GrpcTestService", "method", "subscribe")),
                "retryPolicy", retryPolicy
        );
        return Map.of("methodConfig", List.of(methodConfig));
    }

    private void listenLoop(Subscription subscription) {
        while (active && !Thread.currentThread().isInterrupted()) {
            GrpcTestServiceBlockingStub stub;
            Context.CancellableContext callContext = Context.current().withCancellation();
            synchronized (lock) {
                if (!active || blockingStub == null) {
                    callContext.cancel(null);
                    break;
                }
                stub = blockingStub;
                activeContext = callContext;
            }

            try {
                Iterator<VarPackageEnvelope> iterator = callContext.call(() -> stub.subscribe(subscription));
                while (active && iterator.hasNext()) {
                    VarPackageEnvelope envelope = iterator.next();
                    if (!active) {
                        break;
                    }
                    byte[] raw = envelope.getData().getData().toByteArray();
                    onMessage.accept(MessageEnvelope.unpack(raw));
                }
                if (active) {
                    LOGGER.info("Stream gRPC cerrado por el servidor; reintentando en {} segundos",
                            RETRY_INTERVAL_SECONDS);
                }
            } catch (StatusRuntimeException e) {
                if (!active && e.getStatus().getCode() == Status.Code.CANCELLED) {
                    break;
                }
                LOGGER.warn("Stream gRPC desconectado ({}); reintentando en {} segundos",
                        e.getMessage(), RETRY_INTERVAL_SECONDS);
            } catch (Exception e) {
                if (!active) {
                    break;
                }
                active = false;
                LOGGER.error("Error procesando mensaje gRPC; suscripción detenida", e);
                break;
            } finally {
                synchronized (lock) {
                    if (activeContext == callContext) {
                        activeContext = null;
                    }
                }
                callContext.cancel(null);
            }

            if (active) {
                try {
                    TimeUnit.SECONDS.sleep(RETRY_INTERVAL_SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    @Override
    public void doClose() throws Exception {
        ManagedChannel channelToClose;
        Thread threadToJoin;
        synchronized (lock) {
            active = false;
            if (activeContext != null) {
                activeContext.cancel(null);
                activeContext = null;
            }
            blockingStub = null;
            channelToClose = channel;
            channel = null;
            threadToJoin = listenerThread;
            listenerThread = null;
        }

        if (channelToClose != null && !channelToClose.isShutdown()) {
            channelToClose.shutdown();
            if (!channelToClose.awaitTermination(5, TimeUnit.SECONDS)) {
                channelToClose.shutdownNow();
            }
        }

        if (threadToJoin != null && threadToJoin.isAlive()) {
            threadToJoin.interrupt();
            threadToJoin.join(5000);
            if (threadToJoin.isAlive()) {
                LOGGER.warn("El hilo de GRPCReceiver no se detuvo en 5 segundos");
            }
        }
    }
}
