import logging
import time
from typing import Optional, Set
import zmq

from communications.Strategies import (
    Capability,
    EndpointConfig,
    MessageEnvelope,
    SenderStrategy,
)



from communications.zmq.ZmqSecurityHelper import configureConnectSocket


logger = logging.getLogger(__name__)
PUBSUB_PORT_OFFSET = 1 
MULTICAST_PORT_OFFSET = 2
BROADCAST_PORT_OFFSET = 3

RETRIES = 3     
REQ_TIMEOUT = 3000

class zmqClient(SenderStrategy):

    def __init__(self, config: EndpointConfig):
        super().__init__(config)
        self.context: Optional[zmq.Context] = None

        self.reqSocket: Optional[zmq.Socket]=None
        self.pubSocket: Optional[zmq.Socket]=None
        self.multiSocket: Optional[zmq.Socket]=None
        self.broadcastSocket: Optional[zmq.Socket]=None

        self.poller: Optional[zmq.Poller]=None
        

        

    @property
    def capabilities(self) -> Set[Capability]:
        return {
            Capability.UNICAST,
            Capability.MULTICAST,
            Capability.BROADCAST,
            Capability.PUBSUB,
            Capability.NATIVE_ENCRYPTION
        }

    def start(self) -> float:
        logging.info(f"starting ZMQ client (encription={self.config.use_encryption})")
        start_ns = time.perf_counter_ns()

        self.context=zmq.Context()

        self.reqSocket=self.context.socket(zmq.REQ)
        self.multiSocket=self.context.socket(zmq.PUB)
        self.broadcastSocket=self.context.socket(zmq.PUB)
        self.pubSocket=self.context.socket(zmq.PUB)

        self._configureClientSocket(self.reqSocket)
        self._configureClientSocket(self.multiSocket)
        self._configureClientSocket(self.broadcastSocket)
        self._configureClientSocket(self.pubSocket)

        host=self.config.host
        basePort=self.config.port

        self.reqSocket.connect(f"tcp://{host}:{basePort}")
        self.multiSocket.connect(f"tcp://{host}:{basePort+MULTICAST_PORT_OFFSET}")
        self.broadcastSocket.connect(f"tcp://{host}:{basePort+BROADCAST_PORT_OFFSET}")
        self.pubSocket.connect(f"tcp://{host}:{basePort+PUBSUB_PORT_OFFSET}")


        self.poller=zmq.Poller()
        self.poller.register(self.reqSocket, zmq.POLLIN)


        elapsed_ns= time.perf_counter_ns()-start_ns
        return elapsed_ns/1_000_000.0

    def _configureClientSocket(self, socket: zmq.Socket):
        configureConnectSocket(socket=socket, config=self.config)

        socket.tcp_keepalive = 1
        socket.tcp_keepalive_idle = 10
        socket.tcp_keepalive_intvl = 3
        socket.tcp_keepalive_cnt = 3

        
    def send_unicast(self, payload: bytes, priority: int = 0) -> None:
        defaultTarget = self.config.extra_params.get("targetId") or "receiver-1"
        self.send_unicast(payload=payload, targetId=defaultTarget, priority=priority)
        
        
    import logging
import time
from typing import Optional, Set
import zmq

from Strategies import EndpointConfig, SenderStrategy, Capability
from communications.Strategies import MessageEnvelope  # Ajusta este import a tu ruta real
from ZmqSecurityHelper import configureConnectSocket  # Ajusta este import a tu ruta real

logger = logging.getLogger(__name__)

PUBSUB_PORT_OFFSET = 1
MULTICAST_PORT_OFFSET = 2
BROADCAST_PORT_OFFSET = 3

RETRIES = 3
REQ_TIMEOUT = 3000


class zmqClient(SenderStrategy):

    def __init__(self, config: EndpointConfig):
        super().__init__(config)
        self.context: Optional[zmq.Context] = None

        self.reqSocket: Optional[zmq.Socket] = None
        self.pubSocket: Optional[zmq.Socket] = None
        self.multiSocket: Optional[zmq.Socket] = None
        self.broadcastSocket: Optional[zmq.Socket] = None

        self.poller: Optional[zmq.Poller] = None

    @property
    def capabilities(self) -> Set[Capability]:
        return {
            Capability.UNICAST,
            Capability.MULTICAST,
            Capability.BROADCAST,
            Capability.PUBSUB,
            Capability.NATIVE_ENCRYPTION,
        }

    def start(self) -> float:
        logger.info("Starting ZMQ client (encryption=%s)", self.config.use_encryption)
        start_ns = time.perf_counter_ns()

        self.context = zmq.Context()

        self.reqSocket = self.context.socket(zmq.REQ)
        self.multiSocket = self.context.socket(zmq.PUB)
        self.broadcastSocket = self.context.socket(zmq.PUB)
        self.pubSocket = self.context.socket(zmq.PUB)

        self._configure_client_socket(self.reqSocket)
        self._configure_client_socket(self.multiSocket)
        self._configure_client_socket(self.broadcastSocket)
        self._configure_client_socket(self.pubSocket)

        host = self.config.host
        base_port = self.config.port

        self.reqSocket.connect(f"tcp://{host}:{base_port}")
        self.pubSocket.connect(f"tcp://{host}:{base_port + PUBSUB_PORT_OFFSET}")
        self.multiSocket.connect(f"tcp://{host}:{base_port + MULTICAST_PORT_OFFSET}")
        self.broadcastSocket.connect(f"tcp://{host}:{base_port + BROADCAST_PORT_OFFSET}")

        self.poller = zmq.Poller()
        self.poller.register(self.reqSocket, zmq.POLLIN)

        elapsed_ns = time.perf_counter_ns() - start_ns
        return elapsed_ns / 1_000_000.0

    def _configure_client_socket(self, socket: zmq.Socket) -> None:
        configureConnectSocket(socket=socket, config=self.config)

        socket.tcp_keepalive = 1
        socket.tcp_keepalive_idle = 10
        socket.tcp_keepalive_intvl = 3
        socket.tcp_keepalive_cnt = 3

    def send_unicast(
        self,
        payload: bytes,
        targetId: Optional[str] = None,
        priority: int = 0,
    ) -> None:
        if targetId is None:
            targetId = self.config.extra_params.get("targetId") or "receiver-1"

        packed = self.wrap(payload, priority)
        current_seq = MessageEnvelope.unpack(packed).seq_id
        retries_left = RETRIES

        self.reqSocket.send_multipart([targetId.encode("utf-8"), packed])

        expect_reply = True
        while expect_reply:
            socks = dict(self.poller.poll(REQ_TIMEOUT))

            if socks.get(self.reqSocket) == zmq.POLLIN:
                reply = self.reqSocket.recv_string()
                if not reply:
                    break

                if reply == "ERR:UNREACHABLE":
                    retries_left -= 1
                    if retries_left == 0:
                        logger.warning(
                            "E: target '%s' unreachable after %d retries, abandoning",
                            targetId,
                            RETRIES,
                        )
                        raise TimeoutError(
                            f"Target '{targetId}' unreachable after {RETRIES} retries"
                        )

                    logger.warning(
                        "W: target '%s' unreachable, waiting 200ms and retrying (%d left)",
                        targetId,
                        retries_left,
                    )
                    time.sleep(0.2)
                    self._recreate_and_resend(targetId, packed)
                    continue

                try:
                    if int(reply) == current_seq:
                        logger.debug("I: server replied OK (%s)", reply)
                        expect_reply = False
                    else:
                        logger.error(
                            "E: sequence mismatch from server: expected %d, got %s",
                            current_seq,
                            reply,
                        )
                except ValueError:
                    logger.error("E: malformed reply from server: %s", reply)

            else:
                retries_left -= 1
                if retries_left == 0:
                    logger.warning("E: server seems to be offline, abandoning")
                    raise TimeoutError(
                        f"Server seems to be offline after {RETRIES} retries"
                    )

                logger.warning(
                    "W: no response from server, retrying (%d left)", retries_left
                )
                self._recreate_and_resend(targetId, packed)

    def _recreate_and_resend(self, targetId: str, packed: bytes) -> None:
        self.poller.unregister(self.reqSocket)
        self.reqSocket.close(linger=0)

        logger.info("I: reconnecting REQ socket to server")
        self.reqSocket = self.context.socket(zmq.REQ)
        self._configure_client_socket(self.reqSocket)
        self.reqSocket.connect(f"tcp://{self.config.host}:{self.config.port}")
        self.poller.register(self.reqSocket, zmq.POLLIN)

        self.reqSocket.send_multipart([targetId.encode("utf-8"), packed])

    def send_multicast(self, payload: bytes, group: str, priority: int = 0) -> None:
        if self.multiSocket is None: raise ValueError("multiSocket is null")

        if not group or not group.strip(): raise ValueError("group is not valid")


        packed= self._wrap(payload=payload, priority=priority)
        self.multiSocket.send_multipart([group.encode("utf-8"), packed])

    def send_broadcast(self, payload: bytes, priority: int = 0) -> None:
        if self.broadcastSocket is None: raise ValueError("broadcastSocket is null")
        
        packed= self._wrap(payload=payload, priority=priority)
        self.multiSocket.send(packed)

    def send_topic(self, payload: bytes, topic: str, priority: int = 0) -> None:
        if self.pubSocket is None: raise ValueError("pubSocket is null")
        
        if not topic or not topic.strip(): raise ValueError("group is not valid")

        packed= self._wrap(payload=payload, priority=priority)
        self.pubSocket.send_multipart([topic.encode("utf-8"), packed])

    def flush(self, timeout_seconds: float) -> None:
        linger_ms = int(timeout_seconds * 1000)
        for sock in (self.reqSocket, self.pubSocket, self.multiSocket, self.broadcastSocket):
            if sock is not None:
                sock.linger = linger_ms

    def close(self) -> None:
        self.flush(3.0)
        self.poller = None

        for sock in (self.reqSocket, self.pubSocket, self.multiSocket, self.broadcastSocket):
            if sock is not None:
                sock.close()

        self.reqSocket = None
        self.pubSocket = None
        self.multiSocket = None
        self.broadcastSocket = None

        if self.context is not None:
            self.context.term()
            self.context = None

    