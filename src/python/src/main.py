import argparse
import logging
import signal
import threading
import time

from communications.Strategies import (
    EndpointConfig,
    MessageEnvelope,
    Reliability,
    Topology,
    TransmissionMode,
)
from communications.rabbitmq.RabbitMQPublisher import RabbitMQPublisher
from communications.rabbitmq.RabbitMQReceiver import RabbitMQReceiver

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("main")


def run_subscriber(config: EndpointConfig, topology: Topology, topic_or_group: str | None) -> None:
    recibidos = 0
    stop_event = threading.Event()

    def handle_signal(signum, frame) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    logger.info("Lanzando subscriber RabbitMQ en %s:%d", config.host, config.port)

    def on_message(envelope: MessageEnvelope) -> None:
        nonlocal recibidos
        recibidos += 1
        latency_ms = (time.time_ns() - envelope.timestamp_ns) / 1_000_000.0
        contenido = envelope.payload.decode("utf-8", errors="replace")
        logger.info(
            "Recibido [seq=%d] | Latencia E2E=%.3f ms | Payload='%s'",
            envelope.seq_id,
            latency_ms,
            contenido,
        )

    receiver = RabbitMQReceiver(config, on_message=on_message)
    try:
        receiver.start(topology=topology, topic_or_group=topic_or_group)
        logger.info(
            "Escuchando en topología=%s (Ctrl+C para detener)...",
            topology.value,
        )
        while not stop_event.is_set():
            stop_event.wait(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        logger.info("Deteniendo subscriber RabbitMQ...")
        receiver.close()
        logger.info("Subscriber cerrado. Total mensajes recibidos: %d", recibidos)


def run_publisher(config: EndpointConfig) -> None:
    logger.info("Lanzando publisher RabbitMQ hacia %s:%d", config.host, config.port)
    publisher = RabbitMQPublisher(config)
    try:
        session_setup_ms = publisher.start()
        logger.info("Sesión establecida en %.3f ms", session_setup_ms)

        publisher.send_unicast("hola buenas esto es una prueba".encode("utf-8"))
        publisher.send_broadcast("mensaje broadcast de prueba".encode("utf-8"))

        publisher.flush(5.0)
        logger.info("Mensajes enviados correctamente")
    finally:
        publisher.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Prueba local de RabbitMQPublisher / RabbitMQReceiver")
    parser.add_argument(
        "role",
        choices=["publisher", "client", "producer", "subscriber", "server", "consumer"],
        help="Rol a ejecutar: 'publisher'/'client' o 'subscriber'/'server'",
    )
    parser.add_argument("--host", default="localhost", help="Host del broker (default: localhost)")
    parser.add_argument("--port", type=int, default=5672, help="Puerto del broker (default: 5672)")
    parser.add_argument(
        "--delivery",
        choices=["none", "at_most_once", "at_least_once"],
        default="at_least_once",
        help="Garantía de entrega (default: at_least_once)",
    )
    parser.add_argument(
        "--topology",
        choices=["unicast", "broadcast", "multicast", "pubsub"],
        default="unicast",
        help="Topología de comunicación para el subscriber (default: unicast)",
    )
    parser.add_argument(
        "--target",
        default=None,
        help="Grupo para multicast o topic para pubsub (default: None)",
    )

    args = parser.parse_args()

    match args.delivery:
        case "none":
            reliable = Reliability.NONE
        case "at_most_once":
            reliable = Reliability.AT_MOST_ONE
        case _:
            reliable = Reliability.AT_LEAST_ONE

    config = EndpointConfig(
        host=args.host,
        port=args.port,
        mode=TransmissionMode.STREAM,
        reliable=reliable,
    )

    role = args.role.lower()
    if role in ("publisher", "client", "producer"):
        run_publisher(config)
    else:
        run_subscriber(config, topology=Topology(args.topology), topic_or_group=args.target)


if __name__ == "__main__":
    main()
