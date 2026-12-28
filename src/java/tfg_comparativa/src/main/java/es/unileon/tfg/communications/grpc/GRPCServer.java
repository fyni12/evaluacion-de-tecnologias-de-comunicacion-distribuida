package es.unileon.tfg.communications.grpc;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerCredentials;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.TlsServerCredentials;

public class GRPCServer implements AutoCloseable {

    private static final Logger LOGGER = LogManager.getLogger(GRPCServer.class);
    private static final int MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024;

    private final EndpointConfig config;
    private Server server;

    public GRPCServer(EndpointConfig config) {
        this.config = Objects.requireNonNull(config, "config must not be null");
    }

    public synchronized void start() throws IOException {
        if (server != null && !server.isShutdown()) {
            throw new IllegalStateException("GRPCServer ya está iniciado");
        }

        String token = config.getAuthToken() != null ? config.getAuthToken().trim() : "";
        if (!token.isEmpty() && !config.isUseEncryption()) {
            throw new IllegalArgumentException(
                    "authToken requires useEncryption=true to avoid transmitting bearer tokens in plaintext");
        }

        ServerCredentials credentials = buildServerCredentials();
        ServerBuilder<?> serverBuilder = Grpc.newServerBuilderForPort(config.getPort(), credentials)
                .maxInboundMessageSize(MAX_MESSAGE_SIZE_BYTES)
                .addService(new GRPCServiceImpl());
        if (!token.isEmpty()) {
            serverBuilder.intercept(new BearerAuthServerInterceptor(token));
        }
        this.server = serverBuilder.build().start();

        LOGGER.info("gRPC server started on port {}", config.getPort());
    }

    private ServerCredentials buildServerCredentials() throws IOException {
        if (!config.isUseEncryption()) {
            return InsecureServerCredentials.create();
        }
        if (config.getCertPath() == null || config.getCertPath().isBlank()
                || config.getKeyPath() == null || config.getKeyPath().isBlank()) {
            throw new IllegalArgumentException("certPath y keyPath son obligatorios cuando useEncryption es true");
        }

        TlsServerCredentials.Builder tlsBuilder = TlsServerCredentials.newBuilder()
                .keyManager(new File(config.getCertPath()), new File(config.getKeyPath()));

        if (config.getCaPath() != null && !config.getCaPath().isBlank()) {
            tlsBuilder.trustManager(new File(config.getCaPath()))
                    .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE);
        }
        return tlsBuilder.build();
    }

    @Override
    public synchronized void close() throws InterruptedException {
        if (server != null && !server.isShutdown()) {
            server.shutdown();
            if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                server.shutdownNow();
            }
            server = null;
        }
    }

    private static final class BearerAuthServerInterceptor implements ServerInterceptor {

        private static final Metadata.Key<String> AUTHORIZATION_KEY =
                Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

        private final byte[] expectedHeaderBytes;

        private BearerAuthServerInterceptor(String token) {
            this.expectedHeaderBytes = ("Bearer " + token).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                ServerCall<ReqT, RespT> call,
                Metadata headers,
                ServerCallHandler<ReqT, RespT> next) {
            String authHeader = headers.get(AUTHORIZATION_KEY);
            boolean authorized = authHeader != null && MessageDigest.isEqual(
                    authHeader.getBytes(StandardCharsets.UTF_8),
                    expectedHeaderBytes);
            if (!authorized) {
                LOGGER.warn("Rejected gRPC call '{}': invalid or missing bearer token",
                        call.getMethodDescriptor().getFullMethodName());
                call.close(Status.UNAUTHENTICATED.withDescription("Invalid or missing bearer token"), new Metadata());
                return new ServerCall.Listener<>() {
                };
            }
            return next.startCall(call, headers);
        }
    }
}
