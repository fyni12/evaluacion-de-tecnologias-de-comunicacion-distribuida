import logging
import threading
import time
from typing import Optional
import zmq
from zmq.auth.thread import ThreadAuthenticator

from communications.Strategies import (
    Capability,
    EndpointConfig,
    MessageEnvelope,
    SenderStrategy,
)

from communications.zmq.ZmqSecurityHelper import (
    configureBindSocket,
    configureConnectSocket,
    require_client_keys_dir,
)


logger = logging.getLogger(__name__)

PUBSUB_PORT_OFFSET = 1   
MULTICAST_PORT_OFFSET = 2
BROADCAST_PORT_OFFSET = 3
BACKEND_PORT_OFFSET = 10 
POLL_TIMEOUT_MS = 250    

class ZmqBroker:
    def __init__(self, config:EndpointConfig) -> None:
        self.config=config
        self.running: bool = False
        self._stopped_event = threading.Event()
        self._stopped_event.set()
        self._loop_thread: Optional[threading.Thread] = None

        self.context:Optional[zmq.Context]=None
        self._authenticator: Optional[ThreadAuthenticator] = None

        self.reqSocketFront:Optional[zmq.Socket]=None
        self.multiSocketFront:Optional[zmq.Socket]=None
        self.broadcastSocketFront:Optional[zmq.Socket]=None
        self.pubSocketFront:Optional[zmq.Socket]=None

        self.reqSocketBack:Optional[zmq.Socket]=None
        self.multiSocketBack:Optional[zmq.Socket]=None
        self.broadcastSocketBack:Optional[zmq.Socket]=None
        self.pubSocketBack:Optional[zmq.Socket]=None

        self.poller:Optional[zmq.Poller] = None

    def start(self):
        if self.running: return

        self._loop_thread = threading.current_thread()
        self._stopped_event.clear()
        try:
            self.initSockets()
            self.running=True
            self.runLoop()
        except Exception as e:
            self.running = False
            self.closeResources()
            self._stopped_event.set()
            raise e

    def _bindSocket(self, socket: zmq.Socket, port: int) -> None:
        configureBindSocket(socket, self.config)

        socket.tcp_keepalive = 1
        socket.tcp_keepalive_idle = 10
        socket.tcp_keepalive_intvl = 3
        socket.tcp_keepalive_cnt = 3
        socket.bind(f"tcp://*:{port}")

    def initSockets(self) -> None:
        logger.info("Starting ZMQ broker (encryption=%s)...", self.config.use_encryption)
        base_port = self.config.port

        self.context = zmq.Context()

        if self.config.use_encryption:
            client_keys_dir = require_client_keys_dir(self.config)
            self._authenticator = ThreadAuthenticator(self.context)
            self._authenticator.start()
            self._authenticator.configure_curve(domain="*", location=client_keys_dir)
            logger.info("ZMQ ZAP authenticator started (curveClientKeysDir=%s)", client_keys_dir)

        self.reqSocketFront = self.context.socket(zmq.ROUTER)
        self.pubSocketFront = self.context.socket(zmq.XSUB)
        self.multiSocketFront = self.context.socket(zmq.XSUB)
        self.broadcastSocketFront = self.context.socket(zmq.XSUB)

        self.reqSocketBack = self.context.socket(zmq.ROUTER)
        self.pubSocketBack = self.context.socket(zmq.XPUB)
        self.multiSocketBack = self.context.socket(zmq.XPUB)
        self.broadcastSocketBack = self.context.socket(zmq.XPUB)

        # Si el targetId no está conectado, lanza zmq.error.ZMQError (EHOSTUNREACH) al instante
        self.reqSocketBack.router_mandatory = 1

        self._bindSocket(self.reqSocketFront, base_port)
        self._bindSocket(self.pubSocketFront, base_port + PUBSUB_PORT_OFFSET)
        self._bindSocket(self.multiSocketFront, base_port + MULTICAST_PORT_OFFSET)
        self._bindSocket(self.broadcastSocketFront, base_port + BROADCAST_PORT_OFFSET)

        self._bindSocket(self.reqSocketBack, base_port + BACKEND_PORT_OFFSET)
        self._bindSocket(self.pubSocketBack, base_port + BACKEND_PORT_OFFSET + PUBSUB_PORT_OFFSET)
        self._bindSocket(self.multiSocketBack, base_port + BACKEND_PORT_OFFSET + MULTICAST_PORT_OFFSET)
        self._bindSocket(self.broadcastSocketBack, base_port + BACKEND_PORT_OFFSET + BROADCAST_PORT_OFFSET)

        self.poller = zmq.Poller()
        self.poller.register(self.reqSocketFront, zmq.POLLIN)
        self.poller.register(self.reqSocketBack, zmq.POLLIN)
        self.poller.register(self.pubSocketFront, zmq.POLLIN)
        self.poller.register(self.pubSocketBack, zmq.POLLIN)
        self.poller.register(self.multiSocketFront, zmq.POLLIN)
        self.poller.register(self.multiSocketBack, zmq.POLLIN)
        self.poller.register(self.broadcastSocketFront, zmq.POLLIN)
        self.poller.register(self.broadcastSocketBack, zmq.POLLIN)

        logger.info(
            "ZMQ broker listening on ports %d-%d (front) and %d-%d (back)",
            base_port,
            base_port + 3,
            base_port + BACKEND_PORT_OFFSET,
            base_port + BACKEND_PORT_OFFSET + 3,
        )
    
    def runLoop(self) -> None:
        try:
            while self.running:
                try:
                    socks = dict(self.poller.poll(POLL_TIMEOUT_MS))
                except zmq.ZMQError as e:
                    if e.errno == zmq.ETERM:
                        break
                    raise

                if not socks:
                    continue

                if socks.get(self.reqSocketFront) == zmq.POLLIN:
                    self._routeUnicastRequest()
                if socks.get(self.reqSocketBack) == zmq.POLLIN:
                    self._routeUnicastReply()
                if socks.get(self.pubSocketFront) == zmq.POLLIN:
                    self._forwardMultipart(self.pubSocketFront, self.pubSocketBack)
                if socks.get(self.pubSocketBack) == zmq.POLLIN:
                    self._forwardMultipart(self.pubSocketBack, self.pubSocketFront)
                if socks.get(self.multiSocketFront) == zmq.POLLIN:
                    self._forwardMultipart(self.multiSocketFront, self.multiSocketBack)
                if socks.get(self.multiSocketBack) == zmq.POLLIN:
                    self._forwardMultipart(self.multiSocketBack, self.multiSocketFront)
                if socks.get(self.broadcastSocketFront) == zmq.POLLIN:
                    self._forwardMultipart(self.broadcastSocketFront, self.broadcastSocketBack)
                if socks.get(self.broadcastSocketBack) == zmq.POLLIN:
                    self._forwardMultipart(self.broadcastSocketBack, self.broadcastSocketFront)

        except Exception:
            if self.running:
                logger.exception("Error fatal en el bucle de ZmqBroker")
        finally:
            self.running = False
            self.closeResources()
            self._stopped_event.set()

    def _routeUnicastRequest(self) -> None:
        frames = self.reqSocketFront.recv_multipart()
        if len(frames) < 4:
            logger.warning("Mensaje unicast malformado recibido en frontend")
            return

        client_id, empty, target_id, payload = frames[0], frames[1], frames[2], frames[3]

        try:
            self.reqSocketBack.send_multipart([target_id, client_id, empty, payload])
        except zmq.ZMQError as e:
            if e.errno == zmq.EHOSTUNREACH:
                target_name = target_id.decode("utf-8", errors="replace")
                logger.warning("Destino unicast '%s' no conectado (EHOSTUNREACH)", target_name)
                self.reqSocketFront.send_multipart([client_id, b"", b"ERR:UNREACHABLE"])
            else:
                raise

    def _routeUnicastReply(self) -> None:
        frames = self.reqSocketBack.recv_multipart()
        if len(frames) == 2:
            return

        if len(frames) < 4:
            logger.warning("Respuesta unicast malformada recibida en backend")
            return

        _, client_id, empty, ack_payload = frames[0], frames[1], frames[2], frames[3]
        self.reqSocketFront.send_multipart([client_id, empty, ack_payload])

    def _forwardMultipart(self, src: zmq.Socket, dst: zmq.Socket) -> None:
        frames = src.recv_multipart()
        if frames:
            dst.send_multipart(frames)

    def flush(self, timeout_seconds: float) -> None:
        linger_ms = int(timeout_seconds * 1000)
        sockets = (
            self.reqSocketFront,
            self.pubSocketFront,
            self.multiSocketFront,
            self.broadcastSocketFront,
            self.reqSocketBack,
            self.pubSocketBack,
            self.multiSocketBack,
            self.broadcastSocketBack,
        )
        for sock in sockets:
            if sock is not None:
                sock.linger = linger_ms

    def closeResources(self) -> None:
        if self.context is None and self.poller is None:
            return
        logger.info("Closing ZMQ broker resources...")
        self.flush(0.5)

        self.poller = None

        sockets = (
            self.reqSocketFront,
            self.pubSocketFront,
            self.multiSocketFront,
            self.broadcastSocketFront,
            self.reqSocketBack,
            self.pubSocketBack,
            self.multiSocketBack,
            self.broadcastSocketBack,
        )
        for sock in sockets:
            if sock is not None:
                sock.close()

        self.reqSocketFront = None
        self.pubSocketFront = None
        self.multiSocketFront = None
        self.broadcastSocketFront = None
        self.reqSocketBack = None
        self.pubSocketBack = None
        self.multiSocketBack = None
        self.broadcastSocketBack = None

        if self._authenticator is not None:
            try:
                self._authenticator.stop()
            except Exception as exc:
                logger.warning("Error stopping ZMQ ZAP authenticator: %s", exc)
            self._authenticator = None

        if self.context is not None:
            self.context.term()
            self.context = None

        logger.info("ZMQ broker closed")

    def close(self) -> None:
        was_running = self.running
        self.running = False
        if (
            was_running
            and self._loop_thread is not None
            and threading.current_thread() is not self._loop_thread
        ):
            if not self._stopped_event.wait(timeout=2.0):
                logger.warning("Timeout esperando el cierre del bucle de ZmqBroker")
        elif not was_running:
            self.closeResources()





        
        
