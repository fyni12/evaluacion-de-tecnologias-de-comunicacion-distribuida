package es.unileon.tfg.communications.grpc;

import es.unileon.tfg.communications.grpc.GrpcTestServiceGrpc.GrpcTestServiceBlockingStub;
import es.unileon.tfg.communications.grpc.GrpcTestServiceGrpc.GrpcTestServiceStub;
import es.unileon.tfg.communications.grpc.Test.EmptyMsg;
import es.unileon.tfg.communications.grpc.Test.Suscription;
import es.unileon.tfg.communications.grpc.Test.VarPackage;
import es.unileon.tfg.communications.grpc.Test.VarPackageEnvelope;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Capability;
import es.unileon.tfg.communications.strategies.enums.TransmissionMode;
import io.grpc.*;
import io.grpc.stub.StreamObserver;

import java.io.File;
import java.io.IOException;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.protobuf.ByteString;

public class GRPCClient extends SenderStrategy {

    private static final Logger LOGGER = LogManager.getLogger(GRPCClient.class.getName());
    private static final int MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024;

    private ManagedChannel channel;
    private GrpcTestServiceBlockingStub blockingStub;
    private GrpcTestServiceStub asyncStub;

    // Gestión del stream de cliente (modo STREAM)
    private StreamObserver<VarPackage> requestObserver;
    private CountDownLatch streamFinishLatch;
    private final Object streamLock = new Object();

    // Gestión del stream de reenvío (Multicast / Broadcast)
    private StreamObserver<VarPackageEnvelope> forwardObserver;
    private final Object forwardLock = new Object();
    private String hostName;

    public GRPCClient(EndpointConfig config) {
        super(config);
    
    }
    
    public GRPCClient(EndpointConfig config, String hostName) {
        super(config);
        this.hostName=hostName;
    }

    @Override
    public Set<Capability> getCapabilities() {
        return Set.of(
                Capability.UNICAST,
                Capability.MULTICAST,
                Capability.BROADCAST,
                Capability.STREAMING,
                Capability.NATIVE_ENCRYPTION
        );
    }

    @Override
    public double start() throws Exception {
        long startNs = System.nanoTime();

        ChannelCredentials credentials = buildChannelCredentials();
        this.channel = Grpc.newChannelBuilderForAddress(config.getHost(), config.getPort(), credentials)
                .maxInboundMessageSize(MAX_MESSAGE_SIZE_BYTES)
                .build();

        // Forzamos el establecimiento de conexión y handshake TLS ahora para medir su coste real (Escenario 7)
        waitForChannelReady(this.channel, 5000);

        this.blockingStub = GrpcTestServiceGrpc.newBlockingStub(channel);
        this.asyncStub = GrpcTestServiceGrpc.newStub(channel);

        subscribeToServer();

        if (config.getMode() == TransmissionMode.STREAM) {
            openClientStream();
        }

        long elapsedNs = System.nanoTime() - startNs;
        return elapsedNs / 1_000_000.0; // Retorna tiempo de establecimiento en ms
    }

    private void subscribeToServer() {
        if(this.hostName==null) throw new IllegalArgumentException("porfavor introduzca hostname");

        Suscription subscription = Suscription.newBuilder()
                .setId(this.hostName) // Cambiar por config.getClientId() / config.getId() si EndpointConfig lo define
                .build();

        asyncStub.subscribe(subscription, new StreamObserver<>() {
            @Override
            public void onNext(VarPackage receivedPacket) {
                LOGGER.debug("Paquete recibido por suscripción: " + receivedPacket.getData().size() + " bytes");
            }

            @Override
            public void onError(Throwable t) {
                LOGGER.warn("Error en el stream de suscripción gRPC: " + t.getMessage(), t);
            }

            @Override
            public void onCompleted() {
                LOGGER.info("Stream de suscripción gRPC cerrado por el servidor.");
            }
        });
    }

    private ChannelCredentials buildChannelCredentials() throws IOException {
        if (!config.isUseEncryption()) {
            return InsecureChannelCredentials.create();
        }
        TlsChannelCredentials.Builder tlsBuilder = TlsChannelCredentials.newBuilder();
        if (config.getCaPath() != null) {
            tlsBuilder.trustManager(new File(config.getCaPath()));
        }
        // Si se proveen cert y key del cliente, habilita mTLS (autenticación mutua)
        if (config.getCertPath() != null && config.getKeyPath() != null) {
            tlsBuilder.keyManager(new File(config.getCertPath()), new File(config.getKeyPath()));
        }
        return tlsBuilder.build();
    }

    private void waitForChannelReady(ManagedChannel ch, long timeoutMs) throws Exception {
        ConnectivityState state = ch.getState(true); // 'true' inicia la conexión inmediatamente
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

    private void openClientStream() {
        synchronized (streamLock) {
            this.streamFinishLatch = new CountDownLatch(1);
            this.requestObserver = asyncStub.clientStreamingRPC(new StreamObserver<>() {
                @Override
                public void onNext(VarPackage summaryResponse) {
                    LOGGER.info("Respuesta final del stream recibida: " + summaryResponse.getData().size() + " bytes");
                }

                @Override
                public void onError(Throwable t) {
                    LOGGER.warn("Error en clientStreamingRPC: " + t.getMessage(), t);
                    streamFinishLatch.countDown();
                }

                @Override
                public void onCompleted() {
                    streamFinishLatch.countDown();
                }
            });
        }
    }

    private void openForwardStream() {
        synchronized (forwardLock) {
            this.forwardObserver = asyncStub.forwardMessage(new StreamObserver<>() {
                @Override
                public void onNext(EmptyMsg empty) {
                    // ACK del servidor al cerrar el stream de reenvío
                }

                @Override
                public void onError(Throwable t) {
                    LOGGER.warn("Error en forwardMessage: " + t.getMessage(), t);
                    synchronized (forwardLock) {
                        forwardObserver = null;
                    }
                }

                @Override
                public void onCompleted() {
                    synchronized (forwardLock) {
                        forwardObserver = null;
                    }
                }
            });
        }
    }

    private void sendEnvelope(byte[] payload, String receiverOrGroup, int priority) {
        byte[] packed = wrap(payload, priority);
        VarPackage packet = VarPackage.newBuilder()
                .setData(ByteString.copyFrom(packed))
                .build();

        VarPackageEnvelope envelope = VarPackageEnvelope.newBuilder()
                .setData(packet)
                .setReceiverOrGroup(receiverOrGroup)
                .build();

        synchronized (forwardLock) {
            if (forwardObserver == null) {
                openForwardStream();
            }
            forwardObserver.onNext(envelope);
        }
    }

    @Override
    public void sendUnicast(byte[] payload, int priority) {
        // Empaqueta cabecera binaria de 20 bytes (seqId + timestampNs + priority) + payload
        byte[] packed = wrap(payload, priority);
        VarPackage packet = VarPackage.newBuilder()
                .setData(ByteString.copyFrom(packed))
                .build();

        if (config.getMode() == TransmissionMode.UNARY) {
            blockingStub.unidirectionalRPC(packet);
        } else {
            synchronized (streamLock) {
                if (requestObserver == null) {
                    openClientStream();
                }
                requestObserver.onNext(packet);
            }
        }
    }

    @Override
    public void sendMulticast(byte[] payload, String group, int priority) {
        sendEnvelope(payload, group, priority);
    }

    @Override
    public void sendBroadcast(byte[] payload, int priority) {
        sendEnvelope(payload, "ALL", priority);
    }

    @Override
    public void sendTopic(byte[] payload, String topic, int priority) {
        throw new UnsupportedOperationException("gRPC no soporta pub/sub basado en topics");
    }

    @Override
    public void flush(double timeoutSeconds) throws Exception {
        if (config.getMode() == TransmissionMode.STREAM) {
            CountDownLatch latchToWait;
            synchronized (streamLock) {
                if (requestObserver == null) return;
                requestObserver.onCompleted();
                requestObserver = null;
                latchToWait = streamFinishLatch;
            }
            if (latchToWait != null) {
                boolean completed = latchToWait.await((long) (timeoutSeconds * 1000), TimeUnit.MILLISECONDS);
                if (!completed) {
                    LOGGER.warn("Timeout en flush() esperando cierre del stream gRPC.");
                }
            }
        }
    }

    @Override
    public void close() throws Exception {
        flush(3.0);
        if (channel != null && !channel.isShutdown()) {
            channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}