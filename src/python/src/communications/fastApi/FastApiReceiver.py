import asyncio
import logging
import ssl
import threading
from typing import Callable, Optional

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from communications.Strategies import (
    EndpointConfig,
    MessageEnvelope,
    ReceiverStrategy,
    Topology,
)

logger = logging.getLogger(__name__)


class FastApiReceiver(ReceiverStrategy):
    BROADCAST_DIRECTION = "broadcast"
    TOPIC_PREFIX = "topic."
    MAX_MESSAGE_SIZE = 16 * 1024 * 1024
    RETRY_INTERVAL_SECONDS = 5.0

    def __init__(self, config: EndpointConfig, on_message: Callable[[MessageEnvelope], None]) -> None:
        super().__init__(config, on_message)
        self.basedir: Optional[str] = None
        self._ssl_context: Optional[ssl.SSLContext] = None
        self._additional_headers: Optional[dict[str, str]] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        self._tasks: list[asyncio.Task[None]] = []
        self._websockets: list[ClientConnection] = []

    def _topology_handler(self, topology: Topology, topic_or_group: Optional[str] = None) -> list[str]:
        result: list[str] = []
        match topology:
            case Topology.UNICAST:
                ws_name = self.config.extra_params.get("unicastName", "receiver-1")
                result.append(f"{self.basedir}/subscribe/{ws_name}")
            case Topology.MULTICAST:
                if not topic_or_group:
                    raise ValueError("Se requiere 'topic_or_group' para topología MULTICAST")
                result.append(f"{self.basedir}/subscribe/multicast.{topic_or_group}")
            case Topology.BROADCAST:
                result.append(f"{self.basedir}/subscribe/{self.BROADCAST_DIRECTION}")
            case Topology.PUBSUB:
                if not topic_or_group:
                    raise ValueError("Se requiere 'topic_or_group' para topología PUBSUB")
                result.append(f"{self.basedir}/subscribe/{self.TOPIC_PREFIX}{topic_or_group}")

        if topology != Topology.BROADCAST:
            result.append(f"{self.basedir}/subscribe/{self.BROADCAST_DIRECTION}")

        return result

    def _do_start(self, topology: Topology, topic_or_group: Optional[str] = None) -> None:
        if self._thread is not None and self._thread.is_alive():
            raise RuntimeError("FastApiReceiver ya está iniciado")

        logger.info("starting FastApi Receiver...")

        token = self.config.auth_token.strip() if self.config.auth_token else ""
        if token and not self.config.use_encryption:
            raise ValueError(
                "auth_token requires use_encryption=True to avoid transmitting bearer tokens in plaintext"
            )

        scheme = "wss" if self.config.use_encryption else "ws"
        self.basedir = f"{scheme}://{self.config.host}:{self.config.port}"

        ssl_context: Optional[ssl.SSLContext] = None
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

        additional_headers = {"Authorization": f"Bearer {token}"} if token else None

        self._ssl_context = ssl_context
        self._additional_headers = additional_headers

        uris = self._topology_handler(topology, topic_or_group)
        ready_event = threading.Event()
        startup_error: list[BaseException] = []

        def run_loop() -> None:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            self._loop = loop
            try:
                loop.run_until_complete(self._connect_all(uris))
                loop.call_soon(ready_event.set)
                loop.run_forever()
            except BaseException as exc:
                startup_error.append(exc)
                ready_event.set()
            finally:
                try:
                    loop.run_until_complete(self._cleanup_async())
                finally:
                    loop.close()
                    self._loop = None

        self._thread = threading.Thread(
            target=run_loop,
            daemon=True,
            name="FastApiReceiverThread",
        )
        self._thread.start()

        if not ready_event.wait(timeout=5.0):
            self._do_close()
            raise TimeoutError("Timeout esperando conexión WebSocket en FastApiReceiver")

        if startup_error:
            self._do_close()
            raise startup_error[0]

        logger.info("FastApi Receiver started")

    async def _connect_all(self, uris: list[str]) -> None:
        for uri in uris:
            self._tasks.append(asyncio.create_task(self._listen(uri)))

    async def _listen(self, uri: str) -> None:
        while True:
            ws: Optional[ClientConnection] = None
            try:
                ws = await connect(
                    uri,
                    ssl=self._ssl_context,
                    additional_headers=self._additional_headers,
                    max_size=self.MAX_MESSAGE_SIZE,
                )
                self._websockets.append(ws)
                logger.info("socket connected to the server at %s", uri)
                async for mensaje in ws:
                    if isinstance(mensaje, (bytes, bytearray)):
                        msg = MessageEnvelope.unpack(bytes(mensaje))
                        self.on_message(msg)
            except asyncio.CancelledError:
                raise
            except (ConnectionClosed, OSError, asyncio.TimeoutError) as exc:
                logger.warning(
                    "WebSocket desconectado en %s (%s); reintentando en %.1f segundos",
                    uri,
                    exc,
                    self.RETRY_INTERVAL_SECONDS,
                )
            except Exception:
                if ws is None:
                    logger.exception(
                        "No se pudo conectar a %s; reintentando en %.1f segundos",
                        uri,
                        self.RETRY_INTERVAL_SECONDS,
                    )
                else:
                    raise
            finally:
                if ws is not None:
                    if ws in self._websockets:
                        self._websockets.remove(ws)
                    try:
                        await ws.close()
                    except Exception:
                        logger.exception("Error cerrando WebSocket de %s", uri)

            await asyncio.sleep(self.RETRY_INTERVAL_SECONDS)

    async def _cleanup_async(self) -> None:
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

        for ws in self._websockets:
            try:
                await ws.close()
            except Exception:
                pass
        self._websockets.clear()

    def _do_close(self) -> None:
        loop = self._loop
        thread = self._thread

        if loop is not None and not loop.is_closed():
            if loop.is_running():
                future = asyncio.run_coroutine_threadsafe(self._cleanup_async(), loop)
                try:
                    future.result(timeout=5.0)
                except Exception:
                    logger.warning("Timeout o error cerrando WebSockets en FastApiReceiver")
                loop.call_soon_threadsafe(loop.stop)

        if thread is not None and thread.is_alive():
            thread.join(timeout=5.0)
            if thread.is_alive():
                logger.warning("El hilo de FastApiReceiver no se detuvo en 5 segundos")

        self._thread = None
        self._ssl_context = None
        self._additional_headers = None
