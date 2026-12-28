import asyncio
import hmac
import logging
import ssl
import threading
import time
from pathlib import Path
from typing import Optional

import uvicorn
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect

from communications.Strategies import MessageEnvelope

logger = logging.getLogger(__name__)


class FastApiServer:
    BROADCAST_DIRECTION = "broadcast"
    MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024
    TLS_CIPHERS = "ECDHE+AESGCM:ECDHE+CHACHA20:HIGH:!aNULL:!eNULL:!MD5:!RC4:!3DES"

    def __init__(
        self,
        host: str,
        port: int,
        use_encryption: bool = False,
        cert_path: Optional[str] = None,
        key_path: Optional[str] = None,
        ca_path: Optional[str] = None,
        auth_token: Optional[str] = None,
        allow_unicast_override: bool = False,
    ) -> None:
        normalized_token = auth_token.strip() if auth_token and auth_token.strip() else None
        if normalized_token is not None and not use_encryption:
            raise ValueError(
                "auth_token requires use_encryption=True to avoid transmitting bearer tokens in plaintext"
            )
        if use_encryption:
            if not cert_path or not key_path:
                raise ValueError("cert_path and key_path are required when use_encryption is True")
            for label, path in (("cert_path", cert_path), ("key_path", key_path)):
                if not Path(path).is_file():
                    raise FileNotFoundError(f"TLS {label} not found: {path}")
            if ca_path is not None and not Path(ca_path).is_file():
                raise FileNotFoundError(f"TLS ca_path not found: {ca_path}")

        self.host = host
        self.port = port
        self.use_encryption = use_encryption
        self.cert_path = cert_path
        self.key_path = key_path
        self.ca_path = ca_path
        self.auth_token = normalized_token
        self.allow_unicast_override = allow_unicast_override
        self.app = FastAPI()
        self._server: Optional[uvicorn.Server] = None
        self._thread: Optional[threading.Thread] = None
        self.websockets: dict[str, list[WebSocket] | WebSocket] = {}
        self._setup_routes()
        self.start()

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            raise RuntimeError("FastAPI server is already running")

        ssl_kwargs: dict[str, object] = {}
        if self.use_encryption:
            ssl_kwargs["ssl_certfile"] = self.cert_path
            ssl_kwargs["ssl_keyfile"] = self.key_path
            ssl_kwargs["ssl_version"] = ssl.PROTOCOL_TLS_SERVER
            ssl_kwargs["ssl_ciphers"] = self.TLS_CIPHERS
            if self.ca_path is not None:
                ssl_kwargs["ssl_ca_certs"] = self.ca_path
                ssl_kwargs["ssl_cert_reqs"] = ssl.CERT_REQUIRED

        uvicorn_config = uvicorn.Config(
            app=self.app,
            host=self.host,
            port=self.port,
            log_level="info",
            **ssl_kwargs,
        )
        self._server = uvicorn.Server(uvicorn_config)
        self._thread = threading.Thread(
            target=self._server.run,
            daemon=True,
            name="FastApiServerThread",
        )
        self._thread.start()

        deadline = time.monotonic() + 5.0
        while not self._server.started and self._thread.is_alive() and time.monotonic() < deadline:
            time.sleep(0.05)

        if not self._server.started:
            self._server.should_exit = True
            self._thread.join(timeout=5.0)
            raise RuntimeError(f"FastAPI server failed to start on {self.host}:{self.port}")

        scheme = "https" if self.use_encryption else "http"
        logger.info("FastAPI/Uvicorn iniciado en %s://%s:%s", scheme, self.host, self.port)

    def _remove_websocket(self, name: str, websocket: WebSocket) -> None:
        entry = self.websockets.get(name)
        if isinstance(entry, list):
            entry[:] = [member for member in entry if member is not websocket]
            if not entry:
                self.websockets.pop(name, None)
        elif entry is websocket:
            self.websockets.pop(name, None)

    def _is_authorized(self, authorization: Optional[str]) -> bool:
        if self.auth_token is None:
            return True
        expected = f"Bearer {self.auth_token}"
        return authorization is not None and hmac.compare_digest(authorization, expected)

    def _setup_routes(self) -> None:
        @self.app.websocket("/subscribe/{ws_name}")
        async def subscribe(websocket: WebSocket, ws_name: str) -> None:
            if not self._is_authorized(websocket.headers.get("authorization")):
                logger.warning("Rejected WebSocket '%s': invalid or missing token", ws_name)
                await websocket.close(code=1008)
                return

            is_unicast = "." not in ws_name and ws_name != self.BROADCAST_DIRECTION
            if is_unicast and not self.allow_unicast_override and ws_name in self.websockets:
                logger.warning("Rejected WebSocket '%s': unicast receiver name already connected", ws_name)
                await websocket.close(code=1008)
                return

            await websocket.accept()
            try:
                if is_unicast:
                    previous = self.websockets.get(ws_name)
                    self.websockets[ws_name] = websocket
                    if isinstance(previous, WebSocket):
                        try:
                            await previous.close()
                        except (WebSocketDisconnect, RuntimeError, OSError):
                            logger.warning("Previous receiver '%s' was already disconnected", ws_name)
                else:
                    entry = self.websockets.get(ws_name)
                    if isinstance(entry, list):
                        entry.append(websocket)
                    else:
                        self.websockets[ws_name] = [websocket]

                logger.info("WebSocket '%s' conectado", ws_name)
                while True:
                    message = await websocket.receive()
                    if message["type"] == "websocket.disconnect":
                        break
            except WebSocketDisconnect:
                pass
            finally:
                self._remove_websocket(ws_name, websocket)
                logger.info("WebSocket '%s' desconectado", ws_name)

        @self.app.post("/send/{receiver_direction}")
        async def forward(receiver_direction: str, req: Request) -> dict[str, str]:
            if not self._is_authorized(req.headers.get("authorization")):
                raise HTTPException(status_code=401, detail="Invalid or missing token")

            content_length = req.headers.get("content-length")
            if content_length is not None:
                try:
                    if int(content_length) > self.MAX_MESSAGE_SIZE_BYTES:
                        raise HTTPException(status_code=413, detail="Payload exceeds maximum allowed size")
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail="Invalid Content-Length header") from exc

            body = await req.body()
            if len(body) > self.MAX_MESSAGE_SIZE_BYTES:
                raise HTTPException(status_code=413, detail="Payload exceeds maximum allowed size")

            if len(body) < MessageEnvelope.HEADER_SIZE:
                logger.warning("Malformed package sent to %s", receiver_direction)
                raise HTTPException(status_code=400, detail="Malformed package")

            if receiver_direction == self.BROADCAST_DIRECTION:
                entries = list(self.websockets.items())
            else:
                entry = self.websockets.get(receiver_direction)
                entries = [] if entry is None else [(receiver_direction, entry)]

            recipients = [
                (name, websocket)
                for name, entry in entries
                for websocket in (list(entry) if isinstance(entry, list) else [entry])
            ]
            if not recipients:
                raise HTTPException(
                    status_code=404, detail=f"Receiver '{receiver_direction}' not connected"
                )

            failed = False
            for name, websocket in recipients:
                try:
                    await websocket.send_bytes(body)
                except (WebSocketDisconnect, RuntimeError, OSError):
                    failed = True
                    self._remove_websocket(name, websocket)
                    logger.warning("Receiver '%s' disconnected during send", name)

            if failed:
                raise HTTPException(
                    status_code=410,
                    detail=f"One or more receivers for '{receiver_direction}' disconnected; delivery may be partial",
                )

            return {"status": "sent"}

    async def close(self) -> None:
        if self._server is None or self._thread is None or not self._thread.is_alive():
            return

        self._server.should_exit = True
        await asyncio.to_thread(self._thread.join, 5.0)
        if self._thread.is_alive():
            raise RuntimeError("FastAPI server did not stop within 5 seconds")
