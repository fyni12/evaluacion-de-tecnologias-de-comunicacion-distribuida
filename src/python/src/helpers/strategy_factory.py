import asyncio
from typing import Callable, Optional

from communications.Strategies import (
    EndpointConfig,
    MessageEnvelope,
    ReceiverStrategy,
    SenderStrategy,
)
from helpers.broker import Broker


class _FunctionBroker(Broker):
    """Adapts a technology server/broker object to the Broker interface."""

    def __init__(self, start_fn: Callable[[], None], close_fn: Callable[[], None]) -> None:
        self._start_fn = start_fn
        self._close_fn = close_fn

    def start(self) -> None:
        self._start_fn()

    def close(self) -> None:
        self._close_fn()


class StrategyFactory:
    """Creates the sender, receiver, or broker for a technology without starting it."""

    @staticmethod
    def create_sender(technology: Optional[str], config: EndpointConfig) -> SenderStrategy:
        match StrategyFactory._normalize(technology):
            case "grpc":
                from communications.gRPC.GRPCClient import GrpcSenderStrategy

                return GrpcSenderStrategy(config)
            case "redpanda":
                from communications.redPanda.kafkaProducer import KafkaProducer

                return KafkaProducer(config)
            case "rabbitmq":
                from communications.rabbitmq.RabbitMQPublisher import RabbitMQPublisher

                return RabbitMQPublisher(config)
            case "zeromq":
                from communications.zmq.ZmqClient import zmqClient

                return zmqClient(config)
            case "cyclonedds":
                from communications.cyclonedds.CycloneDDSPublisher import CycloneDDSPublisher

                return CycloneDDSPublisher(config)
            case "fastapi":
                from communications.fastApi.FastApiSender import FastApiSender

                return FastApiSender(config)
            case _:
                raise StrategyFactory._unknown(technology)

    @staticmethod
    def create_receiver(
        technology: Optional[str],
        config: EndpointConfig,
        on_message: Callable[[MessageEnvelope], None],
    ) -> ReceiverStrategy:
        match StrategyFactory._normalize(technology):
            case "grpc":
                from communications.gRPC.GRPCReceiver import GRPCReceiver

                return GRPCReceiver(config, on_message)
            case "redpanda":
                from communications.redPanda.kafkaConsumer import KafkaConsumer

                return KafkaConsumer(config, on_message)
            case "rabbitmq":
                from communications.rabbitmq.RabbitMQReceiver import RabbitMQReceiver

                return RabbitMQReceiver(config, on_message)
            case "zeromq":
                from communications.zmq.ZmqReceiver import zmqReceiver

                return zmqReceiver(config, on_message)
            case "cyclonedds":
                from communications.cyclonedds.CycloneDDSSubscriber import CycloneDDSSubscriber

                return CycloneDDSSubscriber(config, on_message)
            case "fastapi":
                from communications.fastApi.FastApiReceiver import FastApiReceiver

                return FastApiReceiver(config, on_message)
            case _:
                raise StrategyFactory._unknown(technology)

    @staticmethod
    def create_broker(technology: Optional[str], config: EndpointConfig) -> Broker:
        """Only gRPC, ZeroMQ, and FastAPI have a Python broker."""
        match StrategyFactory._normalize(technology):
            case "grpc":
                from communications.gRPC.GRPCServer import GRPCServer

                server = GRPCServer(config)
                return _FunctionBroker(server.start, server.close)
            case "zeromq":
                from communications.zmq.ZmqBroker import ZmqBroker

                broker = ZmqBroker(config)
                return _FunctionBroker(broker.start, broker.close)
            case "fastapi":
                from communications.fastApi.FastApiServer import FastApiServer

                server_holder: list[Optional[FastApiServer]] = [None]

                def start_fastapi() -> None:
                    # FastApiServer starts automatically inside __init__.
                    if server_holder[0] is not None:
                        raise RuntimeError("FastAPI server is already running")
                    server_holder[0] = FastApiServer(
                        host=config.host,
                        port=config.port,
                        use_encryption=config.use_encryption,
                        cert_path=config.cert_path,
                        key_path=config.key_path,
                        ca_path=config.ca_path,
                        auth_token=config.auth_token,
                    )

                def close_fastapi() -> None:
                    server = server_holder[0]
                    if server is not None:
                        asyncio.run(server.close())
                        server_holder[0] = None

                return _FunctionBroker(start_fastapi, close_fastapi)
            case "redpanda" | "rabbitmq" | "cyclonedds":
                raise NotImplementedError(f"There is no Python broker for {technology}")
            case _:
                raise StrategyFactory._unknown(technology)

    @staticmethod
    def _normalize(technology: Optional[str]) -> str:
        if technology is None:
            raise ValueError("TECHNOLOGY is not set")
        return technology.lower()

    @staticmethod
    def _unknown(technology: Optional[str]) -> ValueError:
        return ValueError(f"Unknown technology: {technology}")
