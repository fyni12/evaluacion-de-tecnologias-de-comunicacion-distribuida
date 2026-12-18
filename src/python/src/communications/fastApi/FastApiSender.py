import logging
import time
from typing import Optional, Set

import httpx

from communications.Strategies import (
    Capability,
    EndpointConfig,
    SenderStrategy,
)

logger = logging.getLogger(__name__)


class FastApiSender(SenderStrategy):
    BROADCAST_DIRECTION="broadcast"
    def __init__(self, config: EndpointConfig) -> None:
        super().__init__(config)
        self._client: Optional[httpx.Client] = None
    @property
    def capabilities(self) -> Set[Capability]:
        return {
            Capability.UNICAST,
            Capability.MULTICAST,
            Capability.BROADCAST,
            Capability.STREAMING,
            Capability.NATIVE_ENCRYPTION,
        }

    def start(self) -> float:
        if self._client is not None:
            raise RuntimeError("FastApiSender ya está iniciado")

        start_ns = time.perf_counter_ns()

        scheme = "https" if self.config.use_encryption else "http"
        base_url = f"{scheme}://{self.config.host}:{self.config.port}"

        verify: bool | str = True
        cert: Optional[tuple[str, str]] = None
        if self.config.use_encryption:
            if self.config.ca_path:
                verify = self.config.ca_path
            if self.config.cert_path and self.config.key_path:
                cert = (self.config.cert_path, self.config.key_path)

        client = httpx.Client(
            base_url=base_url,
            verify=verify,
            cert=cert,
            timeout=5.0,
        )
        try:
            # Fuerza el handshake TCP/TLS y precalienta el pool HTTP keep-alive
            response = client.get("/openapi.json")
            response.raise_for_status()
        except Exception:
            client.close()
            raise

        self._client = client
        elapsed_ns = time.perf_counter_ns() - start_ns
        logger.info("FastApiSender conectado a %s en %.2f ms", base_url, elapsed_ns / 1_000_000.0)
        return elapsed_ns / 1_000_000.0


    def _post(self, receiver_direction: str, payload: bytes, priority: int) -> None:
        if self._client is None:
            raise RuntimeError("FastApiSender no está iniciado. Llama a start() primero.")

        msg = self._wrap(payload=payload, priority=priority)
        response = self._client.post(f"/send/{receiver_direction}", content=msg)
        response.raise_for_status()

    def send_unicast(self, payload: bytes, priority: int = 0) -> None:
        receiver_direction = self.config.extra_params.get("unicastName", "receiver-1")
        self._post(receiver_direction, payload, priority)

    def send_multicast(self, payload: bytes, group: str, priority: int = 0) -> None:
        self._post(f"multicast.{group}", payload, priority)

    def send_broadcast(self, payload: bytes, priority: int = 0) -> None:
        self._post(self.BROADCAST_DIRECTION, payload, priority)

    def send_topic(self, payload: bytes, topic: str, priority: int = 0) -> None:
        self._post(topic, payload, priority)

    def flush(self, timeout: float = 5.0) -> None:
        """Asegura que todos los mensajes en buffers internos o streams han salido."""
        # httpx.Client.post() es síncrono: cada envío espera la respuesta del servidor,
        # por lo que no hay buffers pendientes en el cliente.
        _ = timeout

    def close(self) -> None:
        """Cierra canales, streams y libera recursos."""
        if self._client is None:
            return

        self.flush()
        try:
            self._client.close()
        finally:
            self._client = None