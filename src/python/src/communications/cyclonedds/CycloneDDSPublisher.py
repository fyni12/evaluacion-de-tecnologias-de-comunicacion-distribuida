from python.src.communications.Strategies import SenderStrategy
import logging
import time
from typing import Optional, Set


from communications.Strategies import (
    Capability,
    EndpointConfig,
    SenderStrategy,
    TransmissionMode,
)

logger = logging.getLogger(__name__)

class CycloneDDSPublisher (SenderStrategy):
    
        def __init__(self, config: EndpointConfig):
            self.config = config
            self._seq_counter = 0
    
        @property
        def capabilities(self) -> Set[Capability]:
            pass
    
        def start(self) -> float:
            pass
    
        def send_unicast(self, payload: bytes, priority: int = 0) -> None:
            pass
    
        def send_multicast(self, payload: bytes, group: str, priority: int = 0) -> None:
            pass
    
        def send_broadcast(self, payload: bytes, priority: int = 0) -> None:
            pass
    
        def send_topic(self, payload: bytes, topic: str, priority: int = 0) -> None:
            pass
    
        def flush(self, timeout: float = 5.0) -> None:
            pass
    
        def close(self) -> None:
            pass
    