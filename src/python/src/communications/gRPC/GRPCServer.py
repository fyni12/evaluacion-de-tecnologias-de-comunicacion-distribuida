from concurrent import futures
import logging
from typing import Callable, Optional

import grpc

from src.communications.gRPC.GRPCServiceImpl import GrpcServicerImp
import test_pb2
import test_pb2_grpc
from communications.Strategies import (
    EndpointConfig,
    MessageEnvelope,
    ReceiverStrategy,
    Topology,
)

logger = logging.getLogger(__name__)

MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024


class GRPCSerer(ReceiverStrategy):
    """Implementación de ReceiverStrategy para gRPC."""

    def __init__(self, config: EndpointConfig, on_message: Callable[[MessageEnvelope], None]):
        super().__init__(config, on_message)
        self.server: Optional[grpc.Server] = None

    def _do_start(self, topology: Topology, topic_or_group: Optional[str] = None) -> None:
        if topology != Topology.UNICAST:
            raise NotImplementedError("GrpcReceiverStrategy solo soporta Topology.UNICAST")

        options = [
            ("grpc.max_send_message_length", MAX_MESSAGE_SIZE_BYTES),
            ("grpc.max_receive_message_length", MAX_MESSAGE_SIZE_BYTES),
        ]

        self.server = grpc.server(
            futures.ThreadPoolExecutor(max_workers=10),
            options=options,
        )
        test_pb2_grpc.add_GrpcTestServiceServicer_to_server(
            GrpcServicerImp(self.on_message),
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

    def _do_close(self) -> None:
        if self.server is not None:
            self.server.stop(grace=2.0).wait()
            self.server = None