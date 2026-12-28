package es.unileon.tfg.communications.zmq;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.zeromq.SocketType;
import org.zeromq.ZAuth;
import org.zeromq.ZContext;
import org.zeromq.ZMQ;
import org.zeromq.ZMQ.Poller;
import org.zeromq.ZMQ.Socket;
import org.zeromq.ZMQException;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;

public class ZmqBroker implements AutoCloseable {

    private static final Logger LOGGER = LogManager.getLogger(ZmqBroker.class.getName());

    private static final int PUBSUB_PORT_OFFSET = 1;
    private static final int MULTICAST_PORT_OFFSET = 2;
    private static final int BROADCAST_PORT_OFFSET = 3;
    private static final int BACKEND_PORT_OFFSET = 10;
    private static final int POLL_TIMEOUT_MS = 250;

    private final EndpointConfig config;
    private volatile boolean running = false;
    private volatile CountDownLatch stoppedLatch;
    private volatile Thread loopThread;

    private ZContext context;
    private ZAuth zAuth;
    private Poller poller;

    // Frontend (entrada desde Senders)
    private Socket reqSocketFront; // ROUTER (basePort + 0)
    private Socket pubSocketFront; // XSUB (basePort + 1)
    private Socket multiSocketFront; // XSUB (basePort + 2)
    private Socket broadcastSocketFront; // XSUB (basePort + 3)

    // Backend (salida hacia Receivers)
    private Socket reqSocketBack; // ROUTER (basePort + 10)
    private Socket pubSocketBack; // XPUB (basePort + 11)
    private Socket multiSocketBack; // XPUB (basePort + 12)
    private Socket broadcastSocketBack; // XPUB (basePort + 13)

    public ZmqBroker(EndpointConfig config) {
        this.config = config;
    }

    public void start() throws Exception {
        if (this.running) {
            return;
        }
        this.loopThread = Thread.currentThread();
        this.stoppedLatch = new CountDownLatch(1);
        try {
            initSockets();
            this.running = true;
            runLoop();
        } catch (Exception e) {
            this.running = false;
            closeResources();
            if (this.stoppedLatch != null) {
                this.stoppedLatch.countDown();
            }
            throw e;
        }
    }

    private void runLoop() {
        try {
            while (this.running && !Thread.currentThread().isInterrupted()) {
                int rc = this.poller.poll(POLL_TIMEOUT_MS);
                if (rc == -1) {
                    break;
                }
                if (rc == 0) {
                    continue;
                }

                if (this.poller.pollin(0))
                    routeUnicastRequest();
                if (this.poller.pollin(1))
                    routeUnicastReply();
                if (this.poller.pollin(2))
                    forwardMultipart(this.pubSocketFront, this.pubSocketBack);
                if (this.poller.pollin(3))
                    forwardMultipart(this.pubSocketBack, this.pubSocketFront);
                if (this.poller.pollin(4))
                    forwardMultipart(this.multiSocketFront, this.multiSocketBack);
                if (this.poller.pollin(5))
                    forwardMultipart(this.multiSocketBack, this.multiSocketFront);
                if (this.poller.pollin(6))
                    forwardMultipart(this.broadcastSocketFront, this.broadcastSocketBack);
                if (this.poller.pollin(7))
                    forwardMultipart(this.broadcastSocketBack, this.broadcastSocketFront);
            }
        } catch (Exception e) {
            if (this.running) {
                LOGGER.error("Error fatal en el bucle de ZmqBroker", e);
            }
        } finally {
            this.running = false;
            closeResources(); // Cierra todo al terminar el hilo
            if (this.stoppedLatch != null) {
                this.stoppedLatch.countDown();
            }
        }
    }

    private void initSockets() {
        LOGGER.info("Starting ZMQ broker (encryption={})...", this.config.isUseEncryption());
        int basePort = this.config.getPort();

        this.context = new ZContext();

        if (this.config.isUseEncryption()) {
            String clientKeysDir = ZmqSecurityHelper.requireClientKeysDir(this.config);
            this.zAuth = new ZAuth(this.context);
            this.zAuth.configureCurve(clientKeysDir);
            LOGGER.info("ZMQ ZAP authenticator started (curveClientKeysDir={})", clientKeysDir);
        }

        this.reqSocketFront = this.context.createSocket(SocketType.ROUTER);
        this.pubSocketFront = this.context.createSocket(SocketType.XSUB);
        this.multiSocketFront = this.context.createSocket(SocketType.XSUB);
        this.broadcastSocketFront = this.context.createSocket(SocketType.XSUB);

        this.reqSocketBack = this.context.createSocket(SocketType.ROUTER);
        this.pubSocketBack = this.context.createSocket(SocketType.XPUB);
        this.multiSocketBack = this.context.createSocket(SocketType.XPUB);
        this.broadcastSocketBack = this.context.createSocket(SocketType.XPUB);

        // Si el targetId no está conectado, lanza EHOSTUNREACH al instante
        this.reqSocketBack.setRouterMandatory(true);

        bindSocket(this.reqSocketFront, basePort);
        bindSocket(this.pubSocketFront, basePort + PUBSUB_PORT_OFFSET);
        bindSocket(this.multiSocketFront, basePort + MULTICAST_PORT_OFFSET);
        bindSocket(this.broadcastSocketFront, basePort + BROADCAST_PORT_OFFSET);

        bindSocket(this.reqSocketBack, basePort + BACKEND_PORT_OFFSET);
        bindSocket(this.pubSocketBack, basePort + BACKEND_PORT_OFFSET + PUBSUB_PORT_OFFSET);
        bindSocket(this.multiSocketBack, basePort + BACKEND_PORT_OFFSET + MULTICAST_PORT_OFFSET);
        bindSocket(this.broadcastSocketBack, basePort + BACKEND_PORT_OFFSET + BROADCAST_PORT_OFFSET);

        this.poller = this.context.createPoller(8);
        this.poller.register(this.reqSocketFront, Poller.POLLIN); // 0
        this.poller.register(this.reqSocketBack, Poller.POLLIN); // 1
        this.poller.register(this.pubSocketFront, Poller.POLLIN); // 2
        this.poller.register(this.pubSocketBack, Poller.POLLIN); // 3
        this.poller.register(this.multiSocketFront, Poller.POLLIN); // 4
        this.poller.register(this.multiSocketBack, Poller.POLLIN); // 5
        this.poller.register(this.broadcastSocketFront, Poller.POLLIN); // 6
        this.poller.register(this.broadcastSocketBack, Poller.POLLIN); // 7

        LOGGER.info("ZMQ broker listening on ports {}-{} (front) and {}-{} (back)",
                basePort, basePort + 3,
                basePort + BACKEND_PORT_OFFSET, basePort + BACKEND_PORT_OFFSET + 3);
    }

    /**
     * Enruta [clientId, "", targetId, packed] -> [targetId, clientId, "", packed]
     */
    private void routeUnicastRequest() {
        byte[] clientId = this.reqSocketFront.recv(0);
        if (clientId == null)
            return;

        byte[] empty = this.reqSocketFront.recv(0);
        byte[] targetId = this.reqSocketFront.recv(0);
        byte[] payload = this.reqSocketFront.recv(0);

        while (this.reqSocketFront.hasReceiveMore()) {
            this.reqSocketFront.recv(0);
        }

        if (targetId == null || payload == null) {
            LOGGER.warn("Mensaje unicast malformado recibido en frontend");
            return;
        }

        try {
            this.reqSocketBack.sendMore(targetId);
            this.reqSocketBack.sendMore(clientId);
            this.reqSocketBack.sendMore(empty != null ? empty : new byte[0]);
            this.reqSocketBack.send(payload, 0);
        } catch (ZMQException e) {
            if (e.getErrorCode() == ZMQ.Error.EHOSTUNREACH.getCode()) {
                String targetName = new String(targetId, StandardCharsets.UTF_8);
                LOGGER.warn("Destino unicast '{}' no conectado (EHOSTUNREACH)", targetName);
                this.reqSocketFront.sendMore(clientId);
                this.reqSocketFront.sendMore(new byte[0]);
                this.reqSocketFront.send("ERR:UNREACHABLE".getBytes(StandardCharsets.UTF_8), 0);
            } else {
                throw e;
            }
        }
    }

    /**
     * Enruta ACK [targetId, clientId, "", ack] -> [clientId, "", ack]
     */
    private void routeUnicastReply() {
        byte[] targetId = this.reqSocketBack.recv(0);
        if (targetId == null)
            return;

        // Si solo trae un frame más ("HELLO"), es el saludo inicial de registro: lo
        // ignoramos
        byte[] clientId = this.reqSocketBack.recv(0);
        if (!this.reqSocketBack.hasReceiveMore()) {
            return;
        }

        byte[] empty = this.reqSocketBack.recv(0);
        byte[] ackPayload = this.reqSocketBack.recv(0);

        while (this.reqSocketBack.hasReceiveMore()) {
            this.reqSocketBack.recv(0);
        }

        if (clientId == null || ackPayload == null) {
            LOGGER.warn("Respuesta unicast malformada recibida en backend");
            return;
        }

        this.reqSocketFront.sendMore(clientId);
        this.reqSocketFront.sendMore(empty != null ? empty : new byte[0]);
        this.reqSocketFront.send(ackPayload, 0);
    }

    /**
     * Puente genérico multipart para los pares XSUB <-> XPUB.
     */
    private void forwardMultipart(Socket from, Socket to) {
        byte[] frame = from.recv(0);
        if (frame == null)
            return;

        while (from.hasReceiveMore()) {
            to.sendMore(frame);
            frame = from.recv(0);
        }
        to.send(frame, 0);
    }

    private void bindSocket(Socket socket, int port) {
        ZmqSecurityHelper.configureBindSocket(socket, this.config);
        
        socket.setTCPKeepAlive(1);
        socket.setTCPKeepAliveIdle(10);
        socket.setTCPKeepAliveInterval(3);
        socket.setTCPKeepAliveCount(3);
        socket.bind(String.format("tcp://*:%d", port));
    }

    public void flush(double timeoutSeconds) {
        int lingerMs = (int) (timeoutSeconds * 1000);
        if (this.reqSocketFront != null)
            this.reqSocketFront.setLinger(lingerMs);
        if (this.pubSocketFront != null)
            this.pubSocketFront.setLinger(lingerMs);
        if (this.multiSocketFront != null)
            this.multiSocketFront.setLinger(lingerMs);
        if (this.broadcastSocketFront != null)
            this.broadcastSocketFront.setLinger(lingerMs);

        if (this.reqSocketBack != null)
            this.reqSocketBack.setLinger(lingerMs);
        if (this.pubSocketBack != null)
            this.pubSocketBack.setLinger(lingerMs);
        if (this.multiSocketBack != null)
            this.multiSocketBack.setLinger(lingerMs);
        if (this.broadcastSocketBack != null)
            this.broadcastSocketBack.setLinger(lingerMs);
    }

    private synchronized void closeResources() {
        if (this.context == null && this.poller == null) {
            return;
        }
        LOGGER.info("Closing ZMQ broker resources...");
        this.flush(0.5);

        if (this.poller != null) {
            this.poller.close();
            this.poller = null;
        }
        if (this.reqSocketFront != null) {
            this.reqSocketFront.close();
            this.reqSocketFront = null;
        }
        if (this.pubSocketFront != null) {
            this.pubSocketFront.close();
            this.pubSocketFront = null;
        }
        if (this.multiSocketFront != null) {
            this.multiSocketFront.close();
            this.multiSocketFront = null;
        }
        if (this.broadcastSocketFront != null) {
            this.broadcastSocketFront.close();
            this.broadcastSocketFront = null;
        }

        if (this.reqSocketBack != null) {
            this.reqSocketBack.close();
            this.reqSocketBack = null;
        }
        if (this.pubSocketBack != null) {
            this.pubSocketBack.close();
            this.pubSocketBack = null;
        }
        if (this.multiSocketBack != null) {
            this.multiSocketBack.close();
            this.multiSocketBack = null;
        }
        if (this.broadcastSocketBack != null) {
            this.broadcastSocketBack.close();
            this.broadcastSocketBack = null;
        }

        if (this.zAuth != null) {
            try {
                this.zAuth.close();
            } catch (Exception e) {
                LOGGER.warn("Error closing ZMQ ZAP authenticator: {}", e.getMessage());
            }
            this.zAuth = null;
        }

        if (this.context != null) {
            this.context.close();
            this.context = null;
        }
        LOGGER.info("ZMQ broker closed");
    }

    @Override
    public void close() throws Exception {
        this.running = false;
        CountDownLatch latch = this.stoppedLatch;
        if (latch != null && Thread.currentThread() != this.loopThread) {
            if (!latch.await(2, TimeUnit.SECONDS)) {
                LOGGER.warn("Timeout esperando el cierre del bucle de ZmqBroker");
            }
        } else if (latch == null) {
            closeResources();
        }
    }

}