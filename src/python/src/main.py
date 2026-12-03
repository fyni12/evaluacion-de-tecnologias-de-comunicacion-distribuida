import argparse
import logging
import signal
import sys
import time

from communications.Strategies import (
    EndpointConfig,
    MessageEnvelope,
    Topology,
    TransmissionMode,
)
from communications.zmq.ZmqBroker import ZmqBroker
from communications.zmq.ZmqClient import zmqClient
from communications.zmq.ZmqReceiver import zmqReceiver

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Prueba local de ZmqBroker / zmqReceiver / zmqClient"
    )
    parser.add_argument(
        "role",
        choices=["broker", "server", "client"],
        help="Rol a ejecutar: 'broker', 'server' o 'client'",
    )
    parser.add_argument(
        "mode",
        nargs="?",
        choices=["unary", "stream"],
        default="stream",
        help="Modo de transmisión (default: stream)",
    )

    args = parser.parse_args()
    role = args.role.lower()
    mode = TransmissionMode.UNARY if args.mode.lower() == "unary" else TransmissionMode.STREAM

    # Puerto base 5555 (front: 5555..5558, back: 5565..5568) en local
    config = EndpointConfig(host="127.0.0.1", port=5555, mode=mode)
    # Si quieres probar con CurveZMQ descomenta:
    # config.use_encryption = True

    if role == "broker":
        logger.info("Lanzando ZmqBroker en el puerto base %d", config.port)
        broker = ZmqBroker(config)

        def handle_shutdown(signum, frame) -> None:
            logger.info("Deteniendo ZmqBroker...")
            broker.close()

        signal.signal(signal.SIGINT, handle_shutdown)
        signal.signal(signal.SIGTERM, handle_shutdown)

        try:
            # Bloquea el hilo principal hasta Ctrl+C o SIGTERM
            broker.start()
        except KeyboardInterrupt:
            logger.info("Deteniendo ZmqBroker...")
        finally:
            broker.close()

    elif role == "server":
        target_id = "receiver-1"
        config.extra_params = {"targetId": target_id}
        logger.info(
            "Lanzando ZmqReceiver '%s' conectando a %s:%d",
            target_id,
            config.host,
            config.port,
        )

        def on_message(envelope: MessageEnvelope) -> None:
            latency_ms = (time.time_ns() - envelope.timestamp_ns) / 1_000_000.0
            contenido = envelope.payload.decode("utf-8")
            logger.info(
                "Recibido [seq=%d] | Latencia E2E=%.3f ms | Payload='%s'",
                envelope.seq_id,
                latency_ms,
                contenido,
            )

        receiver = zmqReceiver(config, on_message)

        def handle_shutdown(signum, frame) -> None:
            logger.info("Deteniendo ZmqReceiver...")
            receiver.close()

        signal.signal(signal.SIGINT, handle_shutdown)
        signal.signal(signal.SIGTERM, handle_shutdown)

        try:
            # Como zmqReceiver._do_start() entra directamente en loop(), este hilo queda bloqueado aquí
            receiver.start(Topology.UNICAST)
        except KeyboardInterrupt:
            logger.info("Deteniendo ZmqReceiver...")
        finally:
            receiver.close()

    elif role == "client":
        target_id = "receiver-1"
        config.extra_params = {"targetId": target_id}
        logger.info("Lanzando ZmqClient en modo %s hacia '%s'", mode, target_id)

        sender = zmqClient(config)
        try:
            session_setup_ms = sender.start()
            logger.info("Sesión establecida en %.3f ms", session_setup_ms)

            sender.send_unicast("hola buenas esto es una prueba".encode("utf-8"))

            sender.flush(5.0)
            logger.info("Mensaje enviado correctamente")
        finally:
            sender.close()

    else:
        logger.error("Rol desconocido '%s'. Usa 'broker', 'server' o 'client'.", role)
        sys.exit(1)


if __name__ == "__main__":
    main()
