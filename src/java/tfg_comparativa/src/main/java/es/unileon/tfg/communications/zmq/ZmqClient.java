package es.unileon.tfg.communications.zmq;

import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.TimeoutException;

import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Capability;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.zeromq.SocketType;
import org.zeromq.ZContext;
import org.zeromq.ZMQ.Poller;
import org.zeromq.ZMQ.Socket;

public class ZmqClient extends SenderStrategy {

    private static final Logger LOGGER = LogManager.getLogger(ZmqClient.class.getName());

    private ZContext context;

    private final int PUBSUB_PORT_OFFSET = 1;
    private final int MULTICAST_PORT_OFFSET = 2;
    private final int BROADCAST_PORT_OFFSET = 3;

    private final int RETRIES = 3;
    private final int REQ_TIMEOUT = 3000;

    private Socket reqSocket;
    private Socket pubSocket;
    private Socket multiSocket;
    private Socket broadcastSocket;
    private Poller poller;

    public ZmqClient(EndpointConfig config) {
        super(config);
    }

    @Override
    public Set<Capability> getCapabilities() {
        return Set.of(
                Capability.UNICAST,
                Capability.MULTICAST,
                Capability.BROADCAST,
                Capability.PUBSUB,
                Capability.NATIVE_ENCRYPTION);
    }

    @Override
    public double start() throws Exception {
        LOGGER.info("Starting ZMQ client (encryption={})", this.config.isUseEncryption());
        double start_ns = System.nanoTime();

        try {
            this.context = new ZContext();
            this.reqSocket = this.context.createSocket(SocketType.REQ);
            this.pubSocket = this.context.createSocket(SocketType.PUB);
            this.multiSocket = this.context.createSocket(SocketType.PUB);
            this.broadcastSocket = this.context.createSocket(SocketType.PUB);

            // 1. Configurar cifrado CURVE (si config.isUseEncryption() == true) y keepalive
            // ANTES de connect()
            configureClientSocket(this.reqSocket);
            configureClientSocket(this.pubSocket);
            configureClientSocket(this.multiSocket);
            configureClientSocket(this.broadcastSocket);

            // 2. Conectar contra el ZmqRouter
            String host = this.config.getHost();
            int basePort = this.config.getPort();
            this.reqSocket.connect(String.format("tcp://%s:%d", host, basePort));
            this.pubSocket.connect(String.format("tcp://%s:%d", host, basePort + this.PUBSUB_PORT_OFFSET));
            this.multiSocket.connect(String.format("tcp://%s:%d", host, basePort + this.MULTICAST_PORT_OFFSET));
            this.broadcastSocket.connect(String.format("tcp://%s:%d", host, basePort + this.BROADCAST_PORT_OFFSET));

            this.poller = this.context.createPoller(1);
            this.poller.register(this.reqSocket, Poller.POLLIN);

            LOGGER.info("ZMQ client started");

        } catch (Exception e) {
            LOGGER.warn("Client init failure", e);
            throw e;
        }

        double duration_ns = System.nanoTime() - start_ns;
        LOGGER.info("ZMQ client initialized");
        return duration_ns / 1_000_000.0;
    }

    private void configureClientSocket(Socket socket) {
        ZmqSecurityHelper.configureConnectSocket(socket, this.config);

        socket.setTCPKeepAlive(1);
        socket.setTCPKeepAliveIdle(10);
        socket.setTCPKeepAliveInterval(3);
        socket.setTCPKeepAliveCount(3);
    }

    @Override
    public void sendUnicast(byte[] payload, int priority) throws Exception {
        String defaultTarget = (String) this.config.getExtraParams().getOrDefault("targetId", "receiver-1");
        sendUnicast(payload, defaultTarget, priority);
    }

    public void sendUnicast(byte[] payload, String targetId, int priority) throws Exception {
        byte[] packed = wrap(payload, priority);
        long currentSeq = MessageEnvelope.unpack(packed).seqId();
        int retriesLeft = RETRIES;

        this.reqSocket.sendMore(targetId.getBytes(StandardCharsets.UTF_8));
        this.reqSocket.send(packed);

        int expectReply = 1;
        while (expectReply > 0 && !Thread.currentThread().isInterrupted()) {
            int rc = this.poller.poll(REQ_TIMEOUT);
            if (rc == -1) {
                break; // Interrupted
            }

            if (this.poller.pollin(0)) {
                String reply = this.reqSocket.recvStr();
                if (reply == null) {
                    break;
                }

                if ("ERR:UNREACHABLE".equals(reply)) {
                    if (--retriesLeft == 0) {
                        LOGGER.warn("E: target '{}' unreachable after {} retries, abandoning", targetId, RETRIES);
                        throw new TimeoutException(
                                "Target '" + targetId + "' unreachable after " + RETRIES + " retries");
                    }
                    LOGGER.warn("W: target '{}' unreachable, waiting 200ms and retrying ({} left)", targetId,
                            retriesLeft);
                    Thread.sleep(200);
                    recreateAndResend(targetId, packed);
                    continue;
                }

                try {
                    if (Long.parseLong(reply) == currentSeq) {
                        LOGGER.debug("I: server replied OK ({})", reply);
                        expectReply = 0; // Sale del bucle y termina sendUnicast()
                    } else {
                        LOGGER.error("E: sequence mismatch from server: expected {}, got {}", currentSeq, reply);
                    }
                } catch (NumberFormatException e) {
                    LOGGER.error("E: malformed reply from server: {}", reply);
                }

            } else if (--retriesLeft == 0) {
                LOGGER.warn("E: server seems to be offline, abandoning");
                throw new TimeoutException("Server seems to be offline after " + RETRIES + " retries");
            } else {
                LOGGER.warn("W: no response from server, retrying ({} left)", retriesLeft);
                recreateAndResend(targetId, packed);
            }
        }
    }

    private void recreateAndResend(String targetId, byte[] packed) {
        this.poller.unregister(this.reqSocket);
        this.reqSocket.setLinger(0);
        this.reqSocket.close();

        LOGGER.info("I: reconnecting REQ socket to server");
        this.reqSocket = this.context.createSocket(SocketType.REQ);
        configureClientSocket(this.reqSocket);
        this.reqSocket.connect(String.format("tcp://%s:%d", this.config.getHost(), this.config.getPort()));
        this.poller.register(this.reqSocket, Poller.POLLIN);

        this.reqSocket.sendMore(targetId.getBytes(StandardCharsets.UTF_8));
        this.reqSocket.send(packed);
    }

    @Override
    public void sendMulticast(byte[] payload, String group, int priority) throws Exception {
        if (this.multiSocket == null) {
            throw new IllegalStateException("ZmqClient is not started");
        }
        if (group == null || group.isBlank()) {
            throw new IllegalArgumentException("Multicast group cannot be null or blank");
        }
        byte[] packed = wrap(payload, priority);
        this.multiSocket.sendMore(group.getBytes(StandardCharsets.UTF_8));
        this.multiSocket.send(packed);
    }

    @Override
    public void sendBroadcast(byte[] payload, int priority) throws Exception {

        if (this.broadcastSocket == null) {
            throw new IllegalStateException("ZmqClient is not started");
        }
        byte[] packed = wrap(payload, priority);
        this.broadcastSocket.send(packed);

    }

    @Override
    public void sendTopic(byte[] payload, String topic, int priority) throws Exception {
        if (this.pubSocket == null) {
            throw new IllegalStateException("ZmqClient is not started");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("pubsub topic cannot be null or blank");
        }
        byte[] packed = wrap(payload, priority);
        this.pubSocket.sendMore(topic.getBytes(StandardCharsets.UTF_8));
        this.pubSocket.send(packed);
    }

    @Override
    public void flush(double timeoutSeconds) throws Exception {
        int lingerMs = (int) (timeoutSeconds * 1000);
        if (this.reqSocket != null)
            this.reqSocket.setLinger(lingerMs);
        if (this.pubSocket != null)
            this.pubSocket.setLinger(lingerMs);
        if (this.multiSocket != null)
            this.multiSocket.setLinger(lingerMs);
        if (this.broadcastSocket != null)
            this.broadcastSocket.setLinger(lingerMs);
    }

    @Override
    public void close() throws Exception {
        this.flush(3.0);
        if (this.poller != null)
            this.poller.close();
        if (this.reqSocket != null)
            this.reqSocket.close();
        if (this.pubSocket != null)
            this.pubSocket.close();
        if (this.multiSocket != null)
            this.multiSocket.close();
        if (this.broadcastSocket != null)
            this.broadcastSocket.close();
        if (this.context != null) {
            this.context.close();
            this.context = null;
        }
    }

}
