package es.unileon.tfg.communications.grpc;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.google.protobuf.ByteString;

import es.unileon.tfg.communications.grpc.GrpcTestServiceGrpc.GrpcTestServiceBlockingStub;
import es.unileon.tfg.communications.grpc.Test.VarPackage;
import es.unileon.tfg.communications.grpc.Test.VarPackageEnvelope;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Capability;
import io.grpc.ChannelCredentials;
import io.grpc.ConnectivityState;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.TlsChannelCredentials;
import io.grpc.stub.MetadataUtils;

public class GRPCClient extends SenderStrategy {

    private static final String BROADCAST_DIRECTION = "broadcast";
    private static final int RETRY_INTERVAL_SECONDS = 5;
    private static final int MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024;
    private static final Metadata.Key<String> AUTHORIZATION_KEY =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    private ManagedChannel channel;
    private GrpcTestServiceBlockingStub blockingStub;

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
                Capability.NATIVE_ENCRYPTION
        );
    }

    @Override
    protected void doStart() throws Exception {
        if (channel != null) {
            throw new IllegalStateException("GRPCClient ya está iniciado");
        }

        LOGGER.info("Starting gRPC client...");
        ChannelCredentials credentials = buildChannelCredentials();
        this.channel = Grpc.newChannelBuilderForAddress(config.getHost(), config.getPort(), credentials)
                .maxInboundMessageSize(MAX_MESSAGE_SIZE_BYTES)
                .enableRetry()
                .defaultServiceConfig(buildRetryServiceConfig())
                .build();

        waitForChannelReady(this.channel, 5000);

        GrpcTestServiceBlockingStub stub = GrpcTestServiceGrpc.newBlockingStub(channel);
        String token = config.getAuthToken();
        if (token != null && !token.isBlank()) {
            Metadata headers = new Metadata();
            headers.put(AUTHORIZATION_KEY, "Bearer " + token);
            stub = stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
        }
        this.blockingStub = stub;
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

    private void sendEnvelope(byte[] payload, String topic, int priority) {
        if (blockingStub == null) {
            throw new IllegalStateException("GRPCClient no está iniciado");
        }
        byte[] packed = wrap(payload, priority);
        VarPackage packet = VarPackage.newBuilder()
                .setData(ByteString.copyFrom(packed))
                .build();

        VarPackageEnvelope envelope = VarPackageEnvelope.newBuilder()
                .setData(packet)
                .setTopic(topic)
                .build();

        blockingStub.send(envelope);
    }

    @Override
    public void sendUnicast(byte[] payload, int priority) {
        String unicastName = config.getExtraParams()
                .getOrDefault("unicastName", "receiver-1").toString();
        sendEnvelope(payload, unicastName, priority);
    }

    @Override
    public void sendMulticast(byte[] payload, String group, int priority) {
        sendEnvelope(payload, "multicast." + group, priority);
    }

    @Override
    public void sendBroadcast(byte[] payload, int priority) {
        sendEnvelope(payload, BROADCAST_DIRECTION, priority);
    }

    @Override
    public void sendTopic(byte[] payload, String topic, int priority) {
        sendEnvelope(payload, topic, priority);
    }

    @Override
    public void flush(double timeoutSeconds) {
        // Las llamadas unary send() ya confirman entrega en el broker de forma síncrona.
    }

    @Override
    public void close() throws Exception {
        if (channel != null && !channel.isShutdown()) {
            channel.shutdown();
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
            channel = null;
            blockingStub = null;
        }
    }
}
