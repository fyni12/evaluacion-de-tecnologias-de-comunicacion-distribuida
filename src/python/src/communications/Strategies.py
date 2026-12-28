from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Callable, Optional, Dict, Any, Set, final
import logging
import time
import struct
import threading



class Topology(Enum):
    UNICAST = "unicast"       # 1 -> 1
    MULTICAST = "multicast"   # 1 -> Grupo
    BROADCAST = "broadcast"   # 1 -> N[cite: 6]
    PUBSUB = "pubsub"         # Publisher -> Topic -> Subscriber[cite: 6]


class TransmissionMode(Enum):
    UNARY = "unary"           # Petición-respuesta / Confirmación síncrona por mensaje
    STREAM = "stream"         # Flujo continuo / Asíncrono de alto throughput


class Capability(Enum):
    UNICAST = auto()
    MULTICAST = auto()
    BROADCAST = auto()
    PUBSUB = auto()
    STREAMING = auto()
    QOS_PRIORITY = auto()     # Escenario 5: tráfico prioritario[cite: 6]
    QOS_TTL = auto()          # Escenario 5: descarte de datos obsoletos[cite: 6]
    PERSISTENCE = auto()      # Escenario 3 y Métricas: persistencia ante caídas[cite: 5, 8]
    NATIVE_ENCRYPTION = auto()

class Reliability(Enum):
    NONE = auto()
    AT_MOST_ONE = auto()
    AT_LEAST_ONE = auto()
    YES = auto()


@dataclass
class EndpointConfig:
    """Se carga directamente desde tus archivos de experimento (.yaml)[cite: 9]"""
    host: str
    port: int
    mode: TransmissionMode = TransmissionMode.STREAM
    
    # Escenario 7: Seguridad a nivel de transporte/sesión
    use_encryption: bool = False
    cert_path: Optional[str] = None
    key_path: Optional[str] = None
    ca_path: Optional[str] = None
    auth_token: Optional[str] = None

    # Escenario 5: Calidad de servicio[cite: 6]
    reliable: Reliability=Reliability.NONE
    persistent: bool = False
    default_ttl_ms: Optional[int] = None
    extra_params: Dict[str, Any] = field(default_factory=dict)

@dataclass
class MessageEnvelope:
    """
    Cabecera ligera (20 bytes) + payload real.
    Permite al Receiver calcular latencia E2E, pérdidas, duplicados y desorden
    de forma idéntica en las 6 tecnologías[cite: 4, 6, 8].
    """
    seq_id: int
    timestamp_ns: int
    priority: int = 0
    payload: bytes = b""

    # Formato binario fijo: Q (uint64 seq_id) + Q (uint64 timestamp_ns) + I (uint32 priority) = 20 bytes
    _HEADER_FMT = "!QQI"
    HEADER_SIZE = struct.calcsize(_HEADER_FMT)

    def pack(self) -> bytes:
        header = struct.pack(self._HEADER_FMT, self.seq_id, self.timestamp_ns, self.priority)
        return header + self.payload

    @classmethod
    def unpack(cls, raw_data: bytes) -> "MessageEnvelope":
        if raw_data is None or len(raw_data) < cls.HEADER_SIZE:
            raise ValueError(f"Invalid envelope: at least {cls.HEADER_SIZE} bytes are required")
        seq_id, ts_ns, priority = struct.unpack(cls._HEADER_FMT, raw_data[:cls.HEADER_SIZE])
        return cls(
            seq_id=seq_id,
            timestamp_ns=ts_ns,
            priority=priority,
            payload=raw_data[cls.HEADER_SIZE:]
        )


class SenderStrategy(ABC):
    """Interfaz común para todos los Senders (gRPC, Redpanda, ZMQ, RabbitMQ, FastDDS, FastAPI)"""

    def __init__(self, config: EndpointConfig):
        self.config = config
        self.logger = logging.getLogger(
            f"{type(self).__module__}.{type(self).__qualname__}"
        )
        self._seq_counter = 0
        self._seq_lock = threading.Lock()

    def __enter__(self) -> "SenderStrategy":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    @property
    @abstractmethod
    def capabilities(self) -> Set[Capability]:
        """Declara qué soporta nativamente esta tecnología para que el runner lo registre."""
        pass

    def start(self) -> float:
        """
        Inicializa conexiones, canales seguros (TLS/SASL) o streams persistentes.
        Retorna el tiempo en ms que costó establecer la sesión (Escenario 7).
        """
        start_ns = time.perf_counter_ns()
        self._do_start()
        elapsed_ns = time.perf_counter_ns() - start_ns
        return elapsed_ns / 1_000_000.0

    @abstractmethod
    def _do_start(self) -> None:
        """Implementación específica de arranque en cada subclase."""
        pass

    def _wrap(self, payload: bytes, priority: int = 0) -> bytes:
        """Empaqueta el payload con timestamp y número de secuencia justo antes de enviar."""
        with self._seq_lock:
            self._seq_counter += 1
            seq_id = self._seq_counter
        env = MessageEnvelope(
            seq_id=seq_id,
            timestamp_ns=time.time_ns(),
            priority=priority,
            payload=payload
        )
        return env.pack()

    @abstractmethod
    def send_unicast(self, payload: bytes, priority: int = 0) -> None:
        pass

    @abstractmethod
    def send_multicast(self, payload: bytes, group: str, priority: int = 0) -> None:
        pass

    @abstractmethod
    def send_broadcast(self, payload: bytes, priority: int = 0) -> None:
        pass

    @abstractmethod
    def send_topic(self, payload: bytes, topic: str, priority: int = 0) -> None:
        pass

    @abstractmethod
    def flush(self, timeout: float = 5.0) -> None:
        """Asegura que todos los mensajes en buffers internos o streams han salido."""
        pass

    @abstractmethod
    def close(self) -> None:
        """Cierra canales, streams y libera recursos."""
        pass



class ReceiverStrategy(ABC):
    """Interfaz simétrica para el nodo Receiver"""

    def __init__(self, config: EndpointConfig, on_message: Callable[[MessageEnvelope], None]) -> None:
        self.config = config
        self.on_message = on_message
        self._ready: bool = False

    @final
    def start(self, topology: Topology, topic_or_group: Optional[str] = None) -> None:
        """Arranca la escucha en el modo indicado y marca la estrategia como lista."""
        self._do_start(topology, topic_or_group)
        self._ready = True

    @abstractmethod
    def _do_start(self, topology: Topology, topic_or_group: Optional[str] = None) -> None:
        """Implementación específica de arranque en cada subclase."""
        pass

    @property
    def is_ready(self) -> bool:
        return self._ready

    @final
    def close(self) -> None:
        """Cierra recursos y marca la estrategia como no disponible."""
        try:
            self._do_close()
        finally:
            self._ready = False

    @abstractmethod
    def _do_close(self) -> None:
        """Implementación específica de cierre en cada subclase."""
        pass

    # Bonus: permite usar `with strategy:` como equivalente a AutoCloseable en Java
    def __enter__(self) -> "ReceiverStrategy":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()