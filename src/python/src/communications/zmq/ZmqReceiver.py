import logging
from typing import Callable, Optional
import zmq

from communications.Strategies import EndpointConfig, MessageEnvelope, ReceiverStrategy, Topology
from communications.zmq.ZmqSecurityHelper import configureConnectSocket

logger = logging.getLogger(__name__)

REP_PORT_OFFSET = 10
PUBSUB_PORT_OFFSET = 11
MULTICAST_PORT_OFFSET = 12
BROADCAST_PORT_OFFSET = 13
POLL_TIMEOUT_MS = 250

class zmqReceiver(ReceiverStrategy):
    def __init__(self, config: EndpointConfig, on_message: Callable[[MessageEnvelope], None]) -> None:
        super().__init__(config, on_message)

        self.running: bool = False
        self.context: Optional[zmq.Context] = None

        self.repSocket: Optional[zmq.Socket] = None
        self.multiSocket: Optional[zmq.Socket] = None
        self.broadcastSocket: Optional[zmq.Socket] = None
        self.pubsubSocket: Optional[zmq.Socket] = None

        self.poller: Optional[zmq.Poller] = None

    def _do_start(self, topology: Topology, topic_or_group: Optional[str] = None) -> None:
        logger.info("starting receiver...")
        self.context = zmq.Context()

        targetId = self.config.extra_params.get("targetId") or "receiver-1"

        self.repSocket = self.context.socket(zmq.DEALER)
        self.multiSocket = self.context.socket(zmq.SUB)
        self.broadcastSocket = self.context.socket(zmq.SUB)
        self.pubsubSocket = self.context.socket(zmq.SUB)

        for socket in (self.repSocket, self.multiSocket, self.broadcastSocket, self.pubsubSocket):
            self._configureReceiverSocket(socket)

        self.repSocket.identity = targetId.encode("utf-8")

        host = self.config.host
        base_port = self.config.port

        self.repSocket.connect(f"tcp://{host}:{base_port + REP_PORT_OFFSET}")
        self.repSocket.send(b"HELLO")
        self.multiSocket.connect(f"tcp://{host}:{base_port + MULTICAST_PORT_OFFSET}")
        self.broadcastSocket.connect(f"tcp://{host}:{base_port + BROADCAST_PORT_OFFSET}")
        self.pubsubSocket.connect(f"tcp://{host}:{base_port + PUBSUB_PORT_OFFSET}")

        self.poller = zmq.Poller()
        self.poller.register(self.repSocket, zmq.POLLIN)
        self.poller.register(self.multiSocket, zmq.POLLIN)
        self.poller.register(self.broadcastSocket, zmq.POLLIN)
        self.poller.register(self.pubsubSocket, zmq.POLLIN)

        if topology == Topology.MULTICAST and topic_or_group is not None:
            self.multiSocket.subscribe(topic_or_group)
        if topology == Topology.PUBSUB and topic_or_group is not None:
            self.pubsubSocket.subscribe(topic_or_group)
        self.broadcastSocket.subscribe("")

        self.running = True
        logger.info("receiver started")
        self.loop()

    def _configureReceiverSocket(self, socket: zmq.Socket) -> None:
        configureConnectSocket(socket, self.config)

        socket.tcp_keepalive = 1
        socket.tcp_keepalive_idle = 10
        socket.tcp_keepalive_intvl = 3
        socket.tcp_keepalive_cnt = 3

    def loop(self) -> None:
        try:
            while self.running:
                socks = dict(self.poller.poll(POLL_TIMEOUT_MS))
                if not socks:
                    continue

                # 0. Unicast (DEALER): recibe [clientId, "", packed] -> devuelve [clientId, "", seqId]
                if socks.get(self.repSocket) == zmq.POLLIN:
                    frames = self.repSocket.recv_multipart()
                    if len(frames) >= 3 and frames[0] is not None and frames[2] is not None:
                        client_id = frames[0]
                        empty = frames[1]
                        packed = frames[2]
                        envelope = MessageEnvelope.unpack(packed)
                        self.repSocket.send_multipart([
                            client_id,
                            empty if empty is not None else b"",
                            str(envelope.seq_id).encode("utf-8"),
                        ])
                        self._dispatch(envelope)

                # 1. Multicast (SUB): recibe [group, packed]
                if socks.get(self.multiSocket) == zmq.POLLIN:
                    self._receiveTopicFrameAndDispatch(self.multiSocket)

                # 2. Broadcast (SUB): recibe [packed] (1 solo frame)
                if socks.get(self.broadcastSocket) == zmq.POLLIN:
                    frames = self.broadcastSocket.recv_multipart()
                    if frames and frames[0] is not None:
                        self._dispatch(MessageEnvelope.unpack(frames[0]))

                # 3. Pub/Sub (SUB): recibe [topic, packed]
                if socks.get(self.pubsubSocket) == zmq.POLLIN:
                    self._receiveTopicFrameAndDispatch(self.pubsubSocket)
        except Exception:
            logger.exception("Error en el bucle de recepción ZMQ")
        finally:
            self._closeResources()

    def _receiveTopicFrameAndDispatch(self, subsocket: zmq.Socket) -> None:
        frames = subsocket.recv_multipart()
        if len(frames) >= 2 and frames[1] is not None:
            self._dispatch(MessageEnvelope.unpack(frames[1]))

    def _dispatch(self, envelope: MessageEnvelope) -> None:
        if self.on_message is not None and envelope is not None:
            self.on_message(envelope)

    def _closeResources(self) -> None:
        logger.info("Closing ZMQ receiver resources...")
        linger_ms = 500
        for sock in (self.repSocket, self.multiSocket, self.broadcastSocket, self.pubsubSocket):
            if sock is not None:
                if self.poller is not None:
                    try:
                        self.poller.unregister(sock)
                    except Exception:
                        pass
                sock.close(linger=linger_ms)

        self.repSocket = None
        self.multiSocket = None
        self.broadcastSocket = None
        self.pubsubSocket = None
        self.poller = None

        if self.context is not None:
            self.context.term()
            self.context = None
        logger.info("ZMQ receiver closed")

    def _do_close(self) -> None:
        """Implementación específica de cierre en cada subclase."""
        self.running = False