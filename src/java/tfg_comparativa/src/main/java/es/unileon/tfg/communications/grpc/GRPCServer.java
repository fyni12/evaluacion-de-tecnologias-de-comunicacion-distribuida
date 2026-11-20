package es.unileon.tfg.communications.grpc;

import java.io.File;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Topology;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.ServerCredentials;
import io.grpc.TlsServerCredentials;

public class GRPCServer extends ReceiverStrategy {

    private static final Logger LOGGER =  LogManager.getLogger(GRPCServer.class.getName());
    private static final int MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024;

    private Server server;

    public GRPCServer(EndpointConfig config, Consumer<MessageEnvelope> onMessage) {
        super(config, onMessage);
    }

    @Override
    public void start(Topology topology, String topicOrGroup) throws Exception {
        if (topology != Topology.UNICAST) {
            throw new UnsupportedOperationException("GRPCServerTest solo soporta Topology.UNICAST");
        }

        ServerCredentials credentials = buildServerCredentials();
        this.server = Grpc.newServerBuilderForPort(config.getPort(), credentials)
                .maxInboundMessageSize(MAX_MESSAGE_SIZE_BYTES)
                .addService(new GRPCServiceImpl(this.onMessage)) // <-- Pasa el callback onMessage
                .build()
                .start();

        LOGGER.info("Servidor gRPC escuchando en el puerto " + config.getPort());
    }

    private ServerCredentials buildServerCredentials() throws IOException {
        if (!config.isUseEncryption()) {
            return InsecureServerCredentials.create();
        }
        TlsServerCredentials.Builder tlsBuilder = TlsServerCredentials.newBuilder()
                .keyManager(new File(config.getCertPath()), new File(config.getKeyPath()));

        if (config.getCaPath() != null) {
            tlsBuilder.trustManager(new File(config.getCaPath()))
                      .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE);
        }
        return tlsBuilder.build();
    }

    @Override
    public void close() throws Exception {
        if (server != null && !server.isShutdown()) {
            server.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}