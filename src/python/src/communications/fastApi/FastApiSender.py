import ssl
import time
from typing import Optional, Set

import httpx

from communications.Strategies import (
    Capability,
    EndpointConfig,
    SenderStrategy,
)

class FastApiSender(SenderStrategy):
    BROADCAST_DIRECTION = "broadcast"
    TOPIC_PREFIX = "topic."
    RETRY_INTERVAL_SECONDS = 5.0

    def __init__(self, config: EndpointConfig) -> None:
        super().__init__(config)
        self._client: Optional[httpx.Client] = None

    @property
    def capabilities(self) -> Set[Capability]:
        return {
            Capability.UNICAST,
            Capability.MULTICAST,
            Capability.BROADCAST,
            Capability.PUBSUB,
            Capability.STREAMING,
            Capability.NATIVE_ENCRYPTION,
        }

    def _do_start(self) -> None:
        if self._client is not None:
            raise RuntimeError("FastApiSender ya está iniciado")

        self._client = self._connect()
        self.logger.info("FastApiSender conectado a %s", self._client.base_url)

    def _create_client(self) -> httpx.Client:
        token = self.config.auth_token.strip() if self.config.auth_token else ""
        if token and not self.config.use_encryption:
            raise ValueError(
                "auth_token requires use_encryption=True to avoid transmitting bearer tokens in plaintext"
            )

        scheme = "https" if self.config.use_encryption else "http"
        base_url = f"{scheme}://{self.config.host}:{self.config.port}"

        verify: bool | ssl.SSLContext = True
        if self.config.use_encryption:
            has_cert = bool(self.config.cert_path)
            has_key = bool(self.config.key_path)
            if has_cert != has_key:
                raise ValueError("cert_path and key_path must be configured together for mTLS")

            ssl_context = ssl.create_default_context(
                ssl.Purpose.SERVER_AUTH,
                cafile=self.config.ca_path if self.config.ca_path else None,
            )
            ssl_context.minimum_version = ssl.TLSVersion.TLSv1_2
            if has_cert:
                assert self.config.cert_path is not None and self.config.key_path is not None
                ssl_context.load_cert_chain(
                    certfile=self.config.cert_path,
                    keyfile=self.config.key_path,
                )
            verify = ssl_context

        headers: dict[str, str] = {}
        if token:
            headers["Authorization"] = f"Bearer {token}"

        return httpx.Client(
            base_url=base_url,
            verify=verify,
            headers=headers,
            timeout=5.0,
        )

    def _connect(self) -> httpx.Client:
        while True:
            client = self._create_client()
            try:
                # Fuerza el handshake TCP/TLS y precalienta el pool HTTP keep-alive.
                response = client.get("/openapi.json")
                response.raise_for_status()
                return client
            except httpx.TransportError as exc:
                client.close()
                self.logger.warning(
                    "No se pudo conectar con FastAPI (%s); reintentando en %.1f segundos",
                    exc,
                    self.RETRY_INTERVAL_SECONDS,
                )
                time.sleep(self.RETRY_INTERVAL_SECONDS)
            except Exception:
                client.close()
                raise

    def _post(self, receiver_direction: str, payload: bytes, priority: int) -> None:
        if self._client is None:
            raise RuntimeError("FastApiSender no está iniciado. Llama a start() primero.")

        msg = self._wrap(payload=payload, priority=priority)
        while True:
            client = self._client
            if client is None:
                raise RuntimeError("FastApiSender no está iniciado. Llama a start() primero.")

            try:
                response = client.post(f"/send/{receiver_direction}", content=msg)
                response.raise_for_status()
                return
            except httpx.TransportError as exc:
                self.logger.warning(
                    "Fallo de transporte enviando a %s (%s); reconectando y reintentando",
                    receiver_direction,
                    exc,
                )
                client.close()
                if self._client is client:
                    self._client = None
                self._client = self._connect()

    def send_unicast(self, payload: bytes, priority: int = 0) -> None:
        receiver_direction = self.config.extra_params.get("unicastName", "receiver-1")
        self._post(receiver_direction, payload, priority)

    def send_multicast(self, payload: bytes, group: str, priority: int = 0) -> None:
        self._post(f"multicast.{group}", payload, priority)

    def send_broadcast(self, payload: bytes, priority: int = 0) -> None:
        self._post(self.BROADCAST_DIRECTION, payload, priority)

    def send_topic(self, payload: bytes, topic: str, priority: int = 0) -> None:
        self._post(f"{self.TOPIC_PREFIX}{topic}", payload, priority)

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