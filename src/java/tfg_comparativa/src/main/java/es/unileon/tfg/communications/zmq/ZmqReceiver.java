package es.unileon.tfg.communications.zmq;

import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;

import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Topology;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.zeromq.SocketType;
import org.zeromq.ZContext;
import org.zeromq.ZMQ.Poller;
import org.zeromq.ZMQ.Socket;

public class ZmqReceiver extends ReceiverStrategy {

    private static final Logger LOGGER = LogManager.getLogger(ZmqReceiver.class.getName());

    private final int REP_PORT_OFFSET = 10;
    private final int PUBSUB_PORT_OFFSET = 11;
    private final int MULTICAST_PORT_OFFSET = 12;
    private final int BROADCAST_PORT_OFFSET = 13;

    private ZContext context;
    private Poller poller;

    private static final int POLL_TIMEOUT_MS = 250;

    private Socket repSocket;
    private Socket multiSocket;
    private Socket broadcastSocket;
    private Socket pubsubSocket;

    private volatile boolean running = false;
    private Thread loopThread;
    private byte[] multiFilter;
    private byte[] pubsubFilter;

    public ZmqReceiver(EndpointConfig config, Consumer<MessageEnvelope> onMessage) {
        super(config, onMessage);
    }

    @Override
    protected void doStart(Topology topology, String topicOrGroup) throws Exception {
        LOGGER.info("starting receiver ...");
        this.context = new ZContext();

        String targetId = (String) this.config.getExtraParams().getOrDefault("targetId", "receiver-1");

        this.repSocket = this.context.createSocket(SocketType.DEALER);
        this.multiSocket = this.context.createSocket(SocketType.SUB);
        this.broadcastSocket = this.context.createSocket(SocketType.SUB);
        this.pubsubSocket = this.context.createSocket(SocketType.SUB);

        this.configureReceiverSocket(repSocket);
        this.configureReceiverSocket(multiSocket);
        this.configureReceiverSocket(broadcastSocket);
        this.configureReceiverSocket(pubsubSocket);

        this.repSocket.setIdentity(targetId.getBytes(StandardCharsets.UTF_8));

        this.repSocket.connect(String.format("tcp://%s:%d", config.getHost(), config.getPort() + REP_PORT_OFFSET));
        this.repSocket.send("HELLO".getBytes(StandardCharsets.UTF_8));
        this.multiSocket
                .connect(String.format("tcp://%s:%d", config.getHost(), config.getPort() + MULTICAST_PORT_OFFSET));
        this.broadcastSocket
                .connect(String.format("tcp://%s:%d", config.getHost(), config.getPort() + BROADCAST_PORT_OFFSET));
        this.pubsubSocket
                .connect(String.format("tcp://%s:%d", config.getHost(), config.getPort() + PUBSUB_PORT_OFFSET));

        this.poller = this.context.createPoller(4);
        this.poller.register(this.repSocket, Poller.POLLIN);
        this.poller.register(this.multiSocket, Poller.POLLIN);
        this.poller.register(this.broadcastSocket, Poller.POLLIN);
        this.poller.register(this.pubsubSocket, Poller.POLLIN);

        if (topology == Topology.MULTICAST && topicOrGroup != null) {
            this.multiFilter = topicOrGroup.getBytes(StandardCharsets.UTF_8);
            this.multiSocket.subscribe(topicOrGroup);
        }
        if (topology == Topology.PUBSUB && topicOrGroup != null) {
            this.pubsubFilter = topicOrGroup.getBytes(StandardCharsets.UTF_8);
            this.pubsubSocket.subscribe(topicOrGroup);
        }
        this.broadcastSocket.subscribe("");

        this.running = true;
        LOGGER.info("receiver started");
        this.loopThread = new Thread(this::loop, "zmq-receiver-loop");
        this.loopThread.setDaemon(true);
        this.loopThread.start();
    }

    private void configureReceiverSocket(Socket socket) {
        ZmqSecurityHelper.configureConnectSocket(socket, this.config);

        socket.setTCPKeepAlive(1);
        socket.setTCPKeepAliveIdle(10);
        socket.setTCPKeepAliveInterval(3);
        socket.setTCPKeepAliveCount(3);
    }

    private void loop() {
        try {
            while (this.running && !Thread.currentThread().isInterrupted()) {
                int rc = this.poller.poll(POLL_TIMEOUT_MS);
                if (rc == -1) {
                    break;
                }
                if (rc == 0) {
                    continue;
                }

                // 0. Unicast (DEALER): recibe [clientId, "", packed] -> devuelve [clientId, "",
                // seqId]
                if (this.poller.pollin(0)) {
                    byte[] clientId = this.repSocket.recv(0);
                    byte[] empty = this.repSocket.hasReceiveMore() ? this.repSocket.recv(0) : null;
                    byte[] packed = this.repSocket.hasReceiveMore() ? this.repSocket.recv(0) : null;
                    while (this.repSocket.hasReceiveMore()) {
                        this.repSocket.recv(0);
                    }
                    if (clientId != null && packed != null) {
                        MessageEnvelope envelope = MessageEnvelope.unpack(packed);
                        this.repSocket.sendMore(clientId);
                        this.repSocket.sendMore(empty != null ? empty : new byte[0]);
                        this.repSocket.send(String.valueOf(envelope.seqId()));
                        dispatch(envelope);
                    }
                }

                // 1. Multicast (SUB): recibe [group, packed]
                if (this.poller.pollin(1)) {
                    receiveTopicFrameAndDispatch(this.multiSocket, this.multiFilter);
                }

                // 2. Broadcast (SUB): recibe [packed] (1 solo frame)
                if (this.poller.pollin(2)) {
                    byte[] packed = this.broadcastSocket.recv(0);
                    while (this.broadcastSocket.hasReceiveMore()) {
                        this.broadcastSocket.recv(0);
                    }
                    if (packed != null) {
                        dispatch(MessageEnvelope.unpack(packed));
                    }
                }

                // 3. Pub/Sub (SUB): recibe [topic, packed]
                if (this.poller.pollin(3)) {
                    receiveTopicFrameAndDispatch(this.pubsubSocket, this.pubsubFilter);
                }
            }
        } catch (Exception e) {
            LOGGER.error("Error en el bucle de recepción ZMQ", e);

        } finally {
            closeResources();
        }
    }

    private void receiveTopicFrameAndDispatch(Socket subSocket, byte[] expected) throws Exception {
        byte[] headerFrame = subSocket.recv(0);
        if (headerFrame == null) {
            return;
        }
        byte[] packed = subSocket.hasReceiveMore() ? subSocket.recv(0) : null;
        while (subSocket.hasReceiveMore()) {
            subSocket.recv(0);
        }
        // SUB filtering is prefix-based; keep only exact topic/group matches
        if (expected != null && !java.util.Arrays.equals(headerFrame, expected)) {
            return;
        }
        if (packed != null) {
            dispatch(MessageEnvelope.unpack(packed));
        }
    }

    private void dispatch(MessageEnvelope envelope) {
        if (this.onMessage != null && envelope != null) {
            this.onMessage.accept(envelope);
        }
    }

    private void closeResources() {
        LOGGER.info("Closing ZMQ receiver resources...");
        int lingerMs = 500;
        if (this.repSocket != null)
            this.repSocket.setLinger(lingerMs);
        if (this.multiSocket != null)
            this.multiSocket.setLinger(lingerMs);
        if (this.broadcastSocket != null)
            this.broadcastSocket.setLinger(lingerMs);
        if (this.pubsubSocket != null)
            this.pubsubSocket.setLinger(lingerMs);

        if (this.poller != null) {
            this.poller.close();
            this.poller = null;
        }
        if (this.repSocket != null)
            this.repSocket.close();
        if (this.multiSocket != null)
            this.multiSocket.close();
        if (this.broadcastSocket != null)
            this.broadcastSocket.close();
        if (this.pubsubSocket != null)
            this.pubsubSocket.close();

        if (this.context != null) {
            this.context.close();
            this.context = null;
        }
        LOGGER.info("ZMQ receiver closed");
    }

    @Override
    public void doClose() throws Exception {
        this.running = false;
        Thread t = this.loopThread;
        if (t != null && t != Thread.currentThread()) {
            t.join(3000);
        }
        this.loopThread = null;
    }

}
