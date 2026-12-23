package es.unileon.tfg.communications.grpc;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.grpc.GrpcTestServiceGrpc.GrpcTestServiceStub;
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
import io.grpc.TlsChannelCredentials;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;

public class GRPCReceiver extends ReceiverStrategy {

    private static final String BROADCAST_DIRECTION = "broadcast";
    private static final int RETRY_INTERVAL_SECONDS = 5;
    private static final int MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024;
    private static final Metadata.Key<String> AUTHORIZATION_KEY =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    private static final Logger LOGGER = LogManager.getLogger(GRPCReceiver.class);

    private final Object lock = new Object();
    private final Object messageLock = new Object();

    private ManagedChannel channel;
    private GrpcTestServiceStub asyncStub;
    private ScheduledExecutorService scheduler;
    private Subscription subscriptionRequest;
    private Context.CancellableContext activeContext;
    private boolean active;

    public GRPCReceiver(EndpointConfig config, Consumer<MessageEnvelope> onMessage) {
        super(config, onMessage);
    }

    @Override
    protected void doStart(Topology topology, String topicOrGroup) throws Exception {
        synchronized (lock) {
            if (channel != null) {
                throw new IllegalStateException("GRPCReceiver ya está iniciado");
            }

            List<String> topics = buildTopics(topology, topicOrGroup);
            this.subscriptionRequest = Subscription.newBuilder()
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

            GrpcTestServiceStub stub = GrpcTestServiceGrpc.newStub(this.channel);
            String token = config.getAuthToken();
            if (token != null && !token.isBlank()) {
                Metadata headers = new Metadata();
                headers.put(AUTHORIZATION_KEY, "Bearer " + token);
                stub = stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
            }
            this.asyncStub = stub;

            this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "GRPCReceiver-reconnect");
                thread.setDaemon(true);
                return thread;
            });

            this.active = true;
            try {
                connectLocked();
            } catch (RuntimeException e) {
                doClose();
                throw e;
            }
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
                topics.add(topicOrGroup);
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

    private void connect() {
        synchronized (lock) {
            connectLocked();
        }
    }

    private void connectLocked() {
        if (!active || asyncStub == null || subscriptionRequest == null) {
            return;
        }
        if (activeContext != null) {
            activeContext.cancel(null);
            activeContext = null;
        }

        Context.CancellableContext callContext = Context.current().withCancellation();
        activeContext = callContext;

        StreamObserver<VarPackageEnvelope> observer = new StreamObserver<>() {
            @Override
            public void onNext(VarPackageEnvelope envelope) {
                synchronized (messageLock) {
                    synchronized (lock) {
                        if (!active || activeContext != callContext) {
                            return;
                        }
                    }
                    try {
                        byte[] raw = envelope.getData().getData().toByteArray();
                        onMessage.accept(MessageEnvelope.unpack(raw));
                    } catch (RuntimeException e) {
                        synchronized (lock) {
                            active = false;
                            if (activeContext == callContext) {
                                activeContext = null;
                            }
                        }
                        callContext.cancel(e);
                        LOGGER.error("Error procesando mensaje gRPC; suscripción detenida", e);
                    }
                }
            }

            @Override
            public void onError(Throwable t) {
                synchronized (lock) {
                    if (!active || activeContext != callContext) {
                        return;
                    }
                }
                LOGGER.warn("Stream gRPC desconectado ({}); reintentando en {} segundos",
                        t.getMessage(), RETRY_INTERVAL_SECONDS);
                scheduleReconnect(callContext);
            }

            @Override
            public void onCompleted() {
                synchronized (lock) {
                    if (!active || activeContext != callContext) {
                        return;
                    }
                }
                LOGGER.info("Stream gRPC cerrado por el servidor; reintentando en {} segundos",
                        RETRY_INTERVAL_SECONDS);
                scheduleReconnect(callContext);
            }
        };

        callContext.run(() -> asyncStub.subscribe(subscriptionRequest, observer));
    }

    private void scheduleReconnect(Context.CancellableContext finishedContext) {
        synchronized (lock) {
            if (active && activeContext == finishedContext && scheduler != null && !scheduler.isShutdown()) {
                activeContext = null;
                finishedContext.cancel(null);
                scheduler.schedule(this::connect, RETRY_INTERVAL_SECONDS, TimeUnit.SECONDS);
            }
        }
    }

    @Override
    public void doClose() throws Exception {
        ManagedChannel channelToClose;
        synchronized (lock) {
            active = false;
            if (activeContext != null) {
                activeContext.cancel(null);
                activeContext = null;
            }
            if (scheduler != null) {
                scheduler.shutdownNow();
                scheduler = null;
            }
            asyncStub = null;
            subscriptionRequest = null;
            channelToClose = channel;
            channel = null;
        }

        if (channelToClose != null && !channelToClose.isShutdown()) {
            channelToClose.shutdown();
            if (!channelToClose.awaitTermination(5, TimeUnit.SECONDS)) {
                channelToClose.shutdownNow();
            }
        }
    }
}
