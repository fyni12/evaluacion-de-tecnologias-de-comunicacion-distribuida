package es.unileon.tfg.communications.grpc;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.google.protobuf.ByteString;

import es.unileon.tfg.communications.grpc.GrpcTestServiceGrpc.GrpcTestServiceStub;
import es.unileon.tfg.communications.grpc.Test.EmptyMsg;
import es.unileon.tfg.communications.grpc.Test.VarPackage;
import es.unileon.tfg.communications.grpc.Test.VarPackageEnvelope;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Capability;
import io.grpc.ChannelCredentials;
import io.grpc.ConnectivityState;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.TlsChannelCredentials;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;

public class GRPCClient extends SenderStrategy {

    private static final String BROADCAST_DIRECTION = "broadcast";
    private static final int RETRY_INTERVAL_SECONDS = 5;
    private static final int MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024;
    private static final Metadata.Key<String> AUTHORIZATION_KEY =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    private final Object streamLock = new Object();
    private ManagedChannel channel;
    private GrpcTestServiceStub asyncStub;
    private StreamObserver<VarPackageEnvelope> requestObserver;
    private CompletableFuture<Void> streamDoneFuture;
    

    public GRPCClient(EndpointConfig config) {
        super(config);
    }

    @Override
    public Set<Capability> getCapabilities() {
        return Set.of(
                Capability.UNICAST,
                Capability.MULTICAST,
                Capability.BROADCAST,
                Capability.PUBSUB,
                Capability.STREAMING,
                Capability.NATIVE_ENCRYPTION
        );
    }

    @Override
    protected void doStart() throws Exception {
        if (channel != null) {
            throw new IllegalStateException("GRPCClient ya está iniciado");
        }

        String token = config.getAuthToken() != null ? config.getAuthToken().trim() : "";
        if (!token.isEmpty() && !config.isUseEncryption()) {
            throw new IllegalArgumentException(
                    "authToken requires useEncryption=true to avoid transmitting bearer tokens in plaintext");
        }

        LOGGER.info("Starting gRPC client...");
        ChannelCredentials credentials = buildChannelCredentials();
        this.channel = Grpc.newChannelBuilderForAddress(config.getHost(), config.getPort(), credentials)
                .maxInboundMessageSize(MAX_MESSAGE_SIZE_BYTES)
                .enableRetry()
                .defaultServiceConfig(buildRetryServiceConfig())
                .build();

        waitForChannelReady(this.channel, 5000);

        GrpcTestServiceStub stub = GrpcTestServiceGrpc.newStub(channel);
        if (!token.isEmpty()) {
            Metadata headers = new Metadata();
            headers.put(AUTHORIZATION_KEY, "Bearer " + token);
            stub = stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
        }
        this.asyncStub = stub;
        synchronized (streamLock) {
            openStreamLocked();
        }
        LOGGER.info("gRPC client started");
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
                "name", List.of(Map.of("service", "GrpcTestService", "method", "send")),
                "retryPolicy", retryPolicy
        );
        return Map.of("methodConfig", List.of(methodConfig));
    }

    private void waitForChannelReady(ManagedChannel ch, long timeoutMs) throws Exception {
        ConnectivityState state = ch.getState(true);
        long deadline = System.currentTimeMillis() + timeoutMs;

        while (state != ConnectivityState.READY) {
            long remaining = deadline - System.currentTimeMillis();
            if (remaining <= 0) {
                throw new RuntimeException("Timeout esperando conexión gRPC READY. Estado actual: " + state);
            }
            CompletableFuture<Void> stateChanged = new CompletableFuture<>();
            ch.notifyWhenStateChanged(state, () -> stateChanged.complete(null));
            stateChanged.get(remaining, TimeUnit.MILLISECONDS);
            state = ch.getState(false);
        }
    }

    private void openStreamLocked() {
        CompletableFuture<Void> doneFuture = new CompletableFuture<>();
        this.streamDoneFuture = doneFuture;
        this.requestObserver = asyncStub.send(new StreamObserver<EmptyMsg>() {
            @Override
            public void onNext(EmptyMsg value) {
                // Confirmación recibida al completar el stream.
            }

            @Override
            public void onError(Throwable t) {
                doneFuture.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {
                doneFuture.complete(null);
            }
        });
    }

    private void sendEnvelope(byte[] payload, String topic) throws Exception {
        if (asyncStub == null) {
            throw new IllegalStateException("GRPCClient no está iniciado");
        }
        
        VarPackage packet = VarPackage.newBuilder()
                .setData(ByteString.copyFrom(payload))
                .build();

        VarPackageEnvelope envelope = VarPackageEnvelope.newBuilder()
                .setData(packet)
                .setTopic(topic)
                .build();

        synchronized (streamLock) {
            if (requestObserver == null) {
                // flush() half-closes the stream; reopen it lazily so the sender stays usable
                openStreamLocked();
            }
            if (streamDoneFuture != null && streamDoneFuture.isCompletedExceptionally()) {
                try {
                    streamDoneFuture.get();
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause();
                    if (cause instanceof Exception ex) {
                        throw ex;
                    }
                    throw new RuntimeException("Error en el stream de envío gRPC", cause);
                }
            }
            requestObserver.onNext(envelope);
        }
    }

    @Override
    protected  void doSendUnicast(MessageEnvelope envelope) throws Exception {
        String unicastName = config.getExtraParams()
                .getOrDefault("unicastName", "receiver-1").toString();
        sendEnvelope(envelope.pack(), unicastName);
    }

    @Override
    protected  void doSendMulticast(MessageEnvelope envelope, String group) throws Exception {
        sendEnvelope(envelope.pack(), "multicast." + group);
    }

    @Override
    protected  void doSendBroadcast(MessageEnvelope envelope) throws Exception {
        sendEnvelope(envelope.pack(), BROADCAST_DIRECTION);
    }

    @Override
    protected  void doSendTopic(MessageEnvelope envelope, String topic) throws Exception {
        sendEnvelope(envelope.pack(), "topic." + topic);
    }

    @Override
    public void flush(double timeoutSeconds) throws Exception {
        CompletableFuture<Void> doneFuture;
        synchronized (streamLock) {
            StreamObserver<VarPackageEnvelope> observerToComplete = this.requestObserver;
            doneFuture = this.streamDoneFuture;
            this.requestObserver = null;
            this.streamDoneFuture = null;
            if (observerToComplete != null && (doneFuture == null || !doneFuture.isDone())) {
                observerToComplete.onCompleted();
            }
        }
        if (doneFuture != null) {
            long timeoutMs = Math.max(1L, (long) (timeoutSeconds * 1000.0));
            try {
                doneFuture.get(timeoutMs, TimeUnit.MILLISECONDS);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof Exception ex) {
                    throw ex;
                }
                throw new RuntimeException("Error en el stream de envío gRPC", cause);
            }
        }
    }

    @Override
    public void close() throws Exception {
        try {
            flush(5.0);
        } catch (Exception e) {
            LOGGER.warn("Error al vaciar el stream gRPC durante close(): {}", e.getMessage());
        }
        if (channel != null && !channel.isShutdown()) {
            channel.shutdown();
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
            channel = null;
            asyncStub = null;
        }
    }
}
