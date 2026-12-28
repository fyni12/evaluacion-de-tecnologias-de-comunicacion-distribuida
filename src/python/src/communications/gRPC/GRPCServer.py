from concurrent import futures
import hmac
import logging
from pathlib import Path
import sys
from typing import Any, Callable, Optional

import grpc

_GRPC_DIR = str(Path(__file__).resolve().parent)
if _GRPC_DIR not in sys.path:
    sys.path.insert(0, _GRPC_DIR)

import test_pb2_grpc
from communications.Strategies import EndpointConfig
from communications.gRPC.GRPCServiceImpl import GrpcServicerImp

logger = logging.getLogger(__name__)

MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024
# Each subscribe stream holds a worker; Java's default executor is unbounded, so keep this high
MAX_WORKERS = 256


class _BearerAuthInterceptor(grpc.ServerInterceptor):
    """Validates the Authorization Bearer token metadata on every incoming RPC."""

    def __init__(self, expected_token: str) -> None:
        self._expected_header = f"Bearer {expected_token}"

    def intercept_service(
        self,
        continuation: Callable[[grpc.HandlerCallDetails], Optional[grpc.RpcMethodHandler]],
        handler_call_details: grpc.HandlerCallDetails,
    ) -> Optional[grpc.RpcMethodHandler]:
        metadata = dict(handler_call_details.invocation_metadata or ())
        auth_header = metadata.get("authorization")
        authorized = auth_header is not None and hmac.compare_digest(
            auth_header, self._expected_header
        )
        handler = continuation(handler_call_details)
        if authorized or handler is None:
            return handler

        logger.warning(
            "Rejected gRPC call '%s': invalid or missing bearer token",
            handler_call_details.method,
        )

        def _abort(request: Any, context: grpc.ServicerContext) -> None:
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "Invalid or missing bearer token")

        if handler.request_streaming and handler.response_streaming:
            return grpc.stream_stream_rpc_method_handler(_abort)
        if handler.request_streaming and not handler.response_streaming:
            return grpc.stream_unary_rpc_method_handler(_abort)
        if not handler.request_streaming and handler.response_streaming:
            return grpc.unary_stream_rpc_method_handler(_abort)
        return grpc.unary_unary_rpc_method_handler(_abort)


class GRPCServer:
    """Servidor broker gRPC (desacoplado de ReceiverStrategy)."""

    def __init__(self, config: EndpointConfig) -> None:
        self.config = config
        self.server: Optional[grpc.Server] = None

    def start(self) -> None:
        if self.server is not None:
            raise RuntimeError("GRPCServer ya está iniciado")

        token = self.config.auth_token.strip() if self.config.auth_token else ""
        if token and not self.config.use_encryption:
            raise ValueError(
                "auth_token requires use_encryption=True to avoid transmitting bearer tokens in plaintext"
            )

        options = [
            ("grpc.max_send_message_length", MAX_MESSAGE_SIZE_BYTES),
            ("grpc.max_receive_message_length", MAX_MESSAGE_SIZE_BYTES),
        ]
        interceptors: list[grpc.ServerInterceptor] = (
            [_BearerAuthInterceptor(token)] if token else []
        )

        self.server = grpc.server(
            futures.ThreadPoolExecutor(max_workers=MAX_WORKERS),
            interceptors=interceptors,
            options=options,
        )
        test_pb2_grpc.add_GrpcTestServiceServicer_to_server(
            GrpcServicerImp(),
            self.server,
        )

        bind_addr = f"[::]:{self.config.port}"
        if self.config.use_encryption:
            credentials = self._build_server_credentials()
            self.server.add_secure_port(bind_addr, credentials)
        else:
            self.server.add_insecure_port(bind_addr)

        self.server.start()
        logger.info("Servidor gRPC escuchando en el puerto %d", self.config.port)

    def _build_server_credentials(self) -> grpc.ServerCredentials:
        if not self.config.cert_path or not self.config.key_path:
            raise ValueError("cert_path and key_path are required when use_encryption is True")

        with open(self.config.key_path, "rb") as f:
            private_key = f.read()
        with open(self.config.cert_path, "rb") as f:
            cert_chain = f.read()

        root_certs = None
        require_client_auth = False
        if self.config.ca_path:
            with open(self.config.ca_path, "rb") as f:
                root_certs = f.read()
            require_client_auth = True

        return grpc.ssl_server_credentials(
            private_key_certificate_chain_pairs=[(private_key, cert_chain)],
            root_certificates=root_certs,
            require_client_auth=require_client_auth,
        )

    def close(self) -> None:
        if self.server is not None:
            self.server.stop(grace=5.0).wait()
            self.server = None

    def __enter__(self) -> "GRPCServer":
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
