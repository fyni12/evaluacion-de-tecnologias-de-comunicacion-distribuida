import argparse
import threading
import time

from communications.Strategies import (
    EndpointConfig,
    MessageEnvelope,
    Topology,
    TransmissionMode,
    Reliability
)
from communications.redPanda.kafkaConsumer import KafkaConsumer
from communications.redPanda.kafkaProducer import KafkaProducer


def run_consumer(config: EndpointConfig, topology: Topology, topic_or_group: str | None) -> None:
    recibidos = 0
    stop_event = threading.Event()

    def on_message(env: MessageEnvelope) -> None:
        nonlocal recibidos
        recibidos += 1
        latencia_ms = (time.time_ns() - env.timestamp_ns) / 1_000_000.0
        print(
            f"[CONSUMER #{recibidos:02d}] seq={env.seq_id} | "
            f"latencia={latencia_ms:.3f} ms | payload='{env.payload.decode('utf-8')}'"
        )

    consumer = KafkaConsumer(config, on_message=on_message)
    consumer.start(topology=topology, topic_or_group=topic_or_group)
    print(f"[CONSUMER] Escuchando en topología={topology.value} (Ctrl+C para detener)...")

    try:
        while not stop_event.is_set():
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\n[CONSUMER] Deteniendo...")
    finally:
        consumer.close()
        print(f"[CONSUMER] Cerrado. Total mensajes recibidos: {recibidos}")


def run_producer(
    config: EndpointConfig,
    count: int,
    topology: Topology,
    topic_or_group: str | None,
) -> None:
    # Resolvemos el topic de destino exactamente igual que en KafkaConsumer.start()
    if topology == Topology.UNICAST:
        topic = "comms.unicast"
    elif topology == Topology.BROADCAST:
        topic = "comms.broadcast"
    elif topology == Topology.MULTICAST:
        topic = f"comms.multicast.{topic_or_group or 'grupo1'}"
    elif topology == Topology.PUBSUB:
        topic = topic_or_group or "comms.ttl"
    else:
        raise ValueError(f"Topología no soportada: {topology}")

    producer = KafkaProducer(config)
    handshake_ms = producer.start()
    print(f"[PRODUCER] Conectado en {handshake_ms:.3f} ms. Enviando {count} mensajes a '{topic}'...")

    start_ns = time.perf_counter_ns()
    for i in range(1, count + 1):
        mensaje = f"Hola mundo #{i}".encode("utf-8")
        producer.send_topic(payload=mensaje, topic=topic)

    producer.flush(timeout=10.0)
    total_ms = (time.perf_counter_ns() - start_ns) / 1_000_000.0

    producer.close()
    print(f"[PRODUCER] {count} mensajes enviados y confirmados en {total_ms:.3f} ms.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Prueba local de Redpanda KafkaProducer / KafkaConsumer")
    parser.add_argument(
        "role",
        choices=["producer", "consumer"],
        help="Rol a ejecutar: 'producer' o 'consumer'",
    )
    parser.add_argument("--host", default="localhost", help="Host del broker (default: localhost)")
    parser.add_argument("--port", type=int, default=9092, help="Puerto del broker (default: 9092)")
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
        help="Topología de comunicación (default: unicast)",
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

    args = parser.parse_args()

    match args.delivery:
        case "none":
            reliable=Reliability.NONE
        case "at_least_one":
            reliable=Reliability.AT_MOST_ONE
        case _:
            reliable=Reliability.AT_LEAST_ONE



    config = EndpointConfig(
        host=args.host,
        port=args.port,
        mode=TransmissionMode.STREAM,
        reliable=reliable,
    )

    topology = Topology(args.topology)

    if args.role == "consumer":
        run_consumer(config, topology=topology, topic_or_group=args.target)
    else:
        run_producer(config, count=args.count, topology=topology, topic_or_group=args.target)


if __name__ == "__main__":
    main()