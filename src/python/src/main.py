import argparse
import os
import sys
import threading
import time

_CYCLONEDDS_PKG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "communications", "cyclonedds")
if _CYCLONEDDS_PKG_DIR not in sys.path:
    sys.path.insert(0, _CYCLONEDDS_PKG_DIR)

from communications.Strategies import (
    EndpointConfig,
    MessageEnvelope,
    Reliability,
    Topology,
    TransmissionMode,
)
from communications.cyclonedds.CycloneDDSPublisher import CycloneDDSPublisher
from communications.cyclonedds.CycloneDDSSubscriber import CycloneDDSSubscriber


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
        latencia_ms = (time.time_ns() - env.timestamp_ns) / 1_000_000.0
        print(
            f"[CONSUMER #{recibidos:02d}] seq={env.seq_id} | "
            f"latencia={latencia_ms:.3f} ms | payload='{env.payload.decode('utf-8')}'"
        )

    consumer = CycloneDDSSubscriber(config, on_message=on_message)
    consumer.start(topology=topology, topic_or_group=topic_or_group)
    print(f"[CONSUMER] Escuchando en topología={topology.value} (Ctrl+C para detener)...")

    try:
        while not stop_event.is_set():
            stop_event.wait(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        logger.info("Deteniendo subscriber RabbitMQ...")
        receiver.close()
        logger.info("Subscriber cerrado. Total mensajes recibidos: %d", recibidos)


def run_producer(
    config: EndpointConfig,
    count: int,
    topology: Topology,
    topic_or_group: str | None,
) -> None:
    target_label = topic_or_group or ("grupo1" if topology == Topology.MULTICAST else "comms.ttl")

    producer = CycloneDDSPublisher(config)
    handshake_ms = producer.start()
    print(f"[PRODUCER] Conectado en {handshake_ms:.3f} ms. Enviando {count} mensajes ({topology.value})...")

    start_ns = time.perf_counter_ns()
    for i in range(1, count + 1):
        mensaje = f"Hola mundo #{i}".encode("utf-8")
        if topology == Topology.UNICAST:
            producer.send_unicast(payload=mensaje)
        elif topology == Topology.BROADCAST:
            producer.send_broadcast(payload=mensaje)
        elif topology == Topology.MULTICAST:
            producer.send_multicast(payload=mensaje, group=topic_or_group or "grupo1")
        elif topology == Topology.PUBSUB:
            producer.send_topic(payload=mensaje, topic=target_label)
        else:
            raise ValueError(f"Topología no soportada: {topology}")

    producer.flush(timeout=10.0)
    total_ms = (time.perf_counter_ns() - start_ns) / 1_000_000.0

    producer.close()
    print(f"[PRODUCER] {count} mensajes enviados y confirmados en {total_ms:.3f} ms.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Prueba local de CycloneDDSPublisher / CycloneDDSSubscriber")
    parser.add_argument(
        "role",
        choices=["publisher", "client", "producer", "subscriber", "server", "consumer"],
        help="Rol a ejecutar: 'publisher'/'client' o 'subscriber'/'server'",
    )
    parser.add_argument("--host", default="", help="Host/peer (opcional; para unicast sin multicast use CYCLONEDDS_URI)")
    parser.add_argument("--port", type=int, default=0, help="Puerto (opcional, no usado por CycloneDDS)")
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
        default="comms.ttl",
        help="Grupo para multicast (ej. 'grupo1') o topic para pubsub (default: 'comms.ttl')",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=30,
        help="Número de mensajes a enviar si role=producer (default: 30)",
    )
    parser.add_argument(
        "--history",
        choices=["keep_last", "keep_all"],
        default="keep_last",
        help="Política de historial DDS (default: keep_last)",
    )
    parser.add_argument(
        "--history-depth",
        type=int,
        default=10,
        help="Profundidad de historial si --history=keep_last (default: 10)",
    )

    args = parser.parse_args()

    match args.delivery:
        case "none":
            reliable = Reliability.NONE
        case "at_most_once":
            reliable = Reliability.AT_MOST_ONE
            reliable = Reliability.NONE
        case "at_most_once":
            reliable = Reliability.AT_MOST_ONE
        case _:
            reliable = Reliability.AT_LEAST_ONE
            reliable = Reliability.AT_LEAST_ONE

    config = EndpointConfig(
        host=args.host,
        port=args.port,
        mode=TransmissionMode.STREAM,
        reliable=reliable,
        extra_params={
            "unicastName": "receiver-1",
            "historyKind": "KEEP_ALL" if args.history == "keep_all" else "KEEP_LAST",
            "historyDepth": args.history_depth,
        },
    )

    topology = Topology(args.topology)

    if args.role == "consumer":
        run_consumer(config, topology=topology, topic_or_group=args.target)
    else:
        run_subscriber(config, topology=Topology(args.topology), topic_or_group=args.target)


if __name__ == "__main__":
    main()
