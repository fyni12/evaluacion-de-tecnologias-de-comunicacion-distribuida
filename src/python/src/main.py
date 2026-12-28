import argparse
import asyncio
import threading
import time

_CYCLONEDDS_PKG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "communications", "cyclonedds")
if _CYCLONEDDS_PKG_DIR not in sys.path:
    sys.path.insert(0, _CYCLONEDDS_PKG_DIR)

from communications.Strategies import (
    EndpointConfig,
    MessageEnvelope,
    Reliability,
    Reliability,
    Topology,
    TransmissionMode,
)
from communications.fastApi.FastApiReceiver import FastApiReceiver
from communications.fastApi.FastApiSender import FastApiSender
from communications.fastApi.FastApiServer import FastApiServer


def run_server(
    host: str,
    port: int,
    use_encryption: bool,
    cert_path: str | None,
    key_path: str | None,
    ca_path: str | None,
    auth_token: str | None = None,
) -> None:
    server = FastApiServer(
        host=host,
        port=port,
        use_encryption=use_encryption,
        cert_path=cert_path,
        key_path=key_path,
        ca_path=ca_path,
        auth_token=auth_token,
    )
    scheme = "https" if use_encryption else "http"
    print(f"[SERVER] FastAPI escuchando en {scheme}://{host}:{port} (Ctrl+C para detener)...")

    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\n[SERVER] Deteniendo...")
    finally:
        asyncio.run(server.close())
        print("[SERVER] Cerrado.")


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

    consumer = FastApiReceiver(config, on_message=on_message)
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
    sender = FastApiSender(config)
    handshake_ms = sender.start()
    print(f"[PRODUCER] Conectado en {handshake_ms:.3f} ms. Enviando {count} mensajes ({topology.value})...")

    start_ns = time.perf_counter_ns()
    for i in range(1, count + 1):
        mensaje = f"Hola mundo #{i}".encode("utf-8")
        if topology == Topology.UNICAST:
            sender.send_unicast(payload=mensaje)
        elif topology == Topology.BROADCAST:
            sender.send_broadcast(payload=mensaje)
        elif topology == Topology.MULTICAST:
            sender.send_multicast(payload=mensaje, group=topic_or_group or "grupo1")
        elif topology == Topology.PUBSUB:
            sender.send_topic(payload=mensaje, topic=topic_or_group or "comms.ttl")
        else:
            raise ValueError(f"Topología no soportada: {topology}")

    sender.flush(timeout=10.0)
    total_ms = (time.perf_counter_ns() - start_ns) / 1_000_000.0

    sender.close()
    print(f"[PRODUCER] {count} mensajes enviados y confirmados en {total_ms:.3f} ms.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Prueba local de FastAPI (Server / Sender / Receiver)")
    parser.add_argument(
        "role",
        choices=["server", "producer", "consumer"],
        help="Rol a ejecutar: 'server', 'producer' o 'consumer'",
    )
    parser.add_argument("--host", default="localhost", help="Host del servidor FastAPI (default: localhost)")
    parser.add_argument("--port", type=int, default=8000, help="Puerto del servidor FastAPI (default: 8000)")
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
        "--unicast-name",
        default="receiver-1",
        help="Nombre del receptor para topología unicast (default: receiver-1)",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=30,
        help="Número de mensajes a enviar si role=producer (default: 30)",
    )
    parser.add_argument("--tls", action="store_true", help="Habilitar TLS/mTLS")
    parser.add_argument("--cert", default=None, help="Ruta al certificado PEM")
    parser.add_argument("--key", default=None, help="Ruta a la clave privada PEM")
    parser.add_argument("--ca", default=None, help="Ruta al certificado CA PEM")
    parser.add_argument("--auth-token", default=None, help="Token Bearer (el servidor lo valida si se configura)")

    args = parser.parse_args()

    reliability_map = {
        "none": Reliability.NONE,
        "at_most_once": Reliability.AT_MOST_ONE,
        "at_least_once": Reliability.AT_LEAST_ONE,
    }

    if args.role == "server":
        run_server(
            host=args.host,
            port=args.port,
            use_encryption=args.tls,
            cert_path=args.cert,
            key_path=args.key,
            ca_path=args.ca,
            auth_token=args.auth_token,
        )
        return

    config = EndpointConfig(
        host=args.host,
        port=args.port,
        mode=TransmissionMode.STREAM,
        reliable=reliability_map[args.delivery],
        use_encryption=args.tls,
        cert_path=args.cert,
        key_path=args.key,
        ca_path=args.ca,
        auth_token=args.auth_token,
        extra_params={"unicastName": args.unicast_name},
    )

    topology = Topology(args.topology)

    if args.role == "consumer":
        run_consumer(config, topology=topology, topic_or_group=args.target)
    else:
        run_subscriber(config, topology=Topology(args.topology), topic_or_group=args.target)


if __name__ == "__main__":
    main()

