package es.unileon.tfg.communications.grpc;

import java.io.File;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.ServerCredentials;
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

        ServerCredentials credentials = buildServerCredentials();
        this.server = Grpc.newServerBuilderForPort(config.getPort(), credentials)
                .maxInboundMessageSize(MAX_MESSAGE_SIZE_BYTES)
                .addService(new GRPCServiceImpl())
                .build()
                .start();

        LOGGER.info("Servidor gRPC iniciado en el puerto {}", config.getPort());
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
}
