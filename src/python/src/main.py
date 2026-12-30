import logging
import os
from pathlib import Path
import re
import sys
import threading
import time
from typing import Optional

_CYCLONEDDS_PKG_DIR = str(Path(__file__).resolve().parent / "communications" / "cyclonedds")
if _CYCLONEDDS_PKG_DIR not in sys.path:
    sys.path.insert(0, _CYCLONEDDS_PKG_DIR)

from communications.Strategies import Reliability, SenderStrategy, Topology
from dataCollector import DataCollector
from dataCollector.observables import (
    CpuObservable,
    MessageObservable,
    NetworkObservable,
    RamObservable,
    StartTimeObservable,
)
from helpers.endpoint_config_builder import EndpointConfigBuilder
from helpers.strategy_factory import StrategyFactory

logger = logging.getLogger(__name__)

_DURATION_PATTERN = re.compile(
    r"^(?:(?P<hours>\d+(?:\.\d+)?)H)?"
    r"(?:(?P<minutes>\d+(?:\.\d+)?)M)?"
    r"(?:(?P<seconds>\d+(?:\.\d+)?)S)?$",
    re.IGNORECASE,
)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )

    # Set by the orchestrator from the lab file (see labs/example.yaml)
    technology = env("TECHNOLOGY", None)
    node_name = env("NODE_NAME", None)
    role = env("ROLE", "") or ""  # sender | receiver | broker
    host = env("HOST", "localhost") or "localhost"
    port = int(env("PORT", "0") or "0")

    topology = Topology((env("TOPOLOGY", "pubsub") or "pubsub").lower())
    target = env("TARGET", "bench") or "bench"

    message_type = env("MSG_TYPE", "random") or "random"  # random | msg | file
    message_size_bytes = parse_size(env("MSG_SIZE", "200B") or "200B")
    message_text = env("MSG_TEXT", None)
    message_path = env("MSG_PATH", None)

    # DURATION replaces MSG_COUNT when set
    duration = parse_duration(env("DURATION", None))
    message_count = int(env("MSG_COUNT", "10000" if duration is None else "0") or "0")
    rate = int(env("RATE", "0") or "0")  # 0 = maximum

    reliability = Reliability[(env("RELIABILITY", "AT_LEAST_ONE") or "AT_LEAST_ONE").upper()]
    persistent = parse_bool(env("PERSISTENT", "false") or "false")
    priority = int(env("PRIORITY", "0") or "0")
    ttl = env("TTL_MS", None)
    ttl_ms = None if ttl is None else int(ttl)

    security = parse_bool(env("SECURITY", "false") or "false")
    cert_path = env("CERT_PATH", None)
    key_path = env("KEY_PATH", None)
    ca_path = env("CA_PATH", None)
    auth_token = env("AUTH_TOKEN", None)

    extra_params_json = env("EXTRA_PARAMS", "{}") or "{}"

    pooling_rate = int(env("POOLING_RATE", "1") or "1")
    polling_interval_ms = max(1, pooling_rate) * 1000

    influx_host = env("INFLUXDB_HOST", "localhost") or "localhost"
    influx_port = int(env("INFLUXDB_PORT", "8086") or "8086")
    influx_database = env("INFLUXDB_DATABASE", "metrics") or "metrics"
    influx_token = env("INFLUXDB_TOKEN", None)

    equipment = node_name or (f"{technology}-{role}" if technology else host)

    builder = (
        EndpointConfigBuilder()
        .host(host)
        .port(port)
        .reliability(reliability)
        .persistent(persistent)
        .ttl_ms(ttl_ms)
        .extra_params_json(extra_params_json)
    )
    if security:
        builder.security(cert_path, key_path, ca_path, auth_token)
    if topology == Topology.UNICAST:
        builder.unicast_name(target)
    config = builder.build()

    with (
        create_collector(influx_host, influx_port, influx_token, influx_database) as collector,
        CpuObservable(equipment, CpuObservable.DEFAULT_MEASUREMENT, polling_interval_ms) as cpu_observable,
        RamObservable(equipment, RamObservable.DEFAULT_MEASUREMENT, polling_interval_ms) as ram_observable,
        NetworkObservable(
            equipment,
            NetworkObservable.DEFAULT_MEASUREMENT,
            polling_interval_ms,
        ) as network_observable,
    ):
        message_observable = MessageObservable(equipment)
        start_time_observable = StartTimeObservable(equipment)

        cpu_observable.add_observer(collector)
        ram_observable.add_observer(collector)
        network_observable.add_observer(collector)
        message_observable.add_observer(collector)
        start_time_observable.add_observer(collector)

        cpu_observable.start()
        ram_observable.start()
        network_observable.start()
        start_time_observable.record_start()

        match role.lower():
            case "sender":
                payload = create_payload(message_type, message_size_bytes, message_text, message_path)
                with StrategyFactory.create_sender(technology, config) as sender:
                    sender.set_message_observable(message_observable)
                    send_messages(
                        sender=sender,
                        payload=payload,
                        topology=topology,
                        target=target,
                        priority=priority,
                        message_count=message_count,
                        duration_seconds=duration,
                        rate=rate,
                        start_time_observable=start_time_observable,
                    )
            case "receiver":
                with StrategyFactory.create_receiver(
                    technology,
                    config,
                    lambda envelope: logger.debug("Received seq=%d", envelope.seq_id),
                ) as receiver:
                    receiver.set_message_observable(message_observable)
                    topic_or_group = None if topology == Topology.BROADCAST else target
                    receiver.start(topology, topic_or_group)
                    logger.info("Receiver started (topology=%s, target=%s)", topology, topic_or_group)
                    threading.Event().wait()
            case "broker":
                with StrategyFactory.create_broker(technology, config) as broker:
                    broker.start()
                    logger.info("Broker started (%s:%d)", host, port)
                    threading.Event().wait()
            case _:
                raise ValueError(f"ROLE must be sender, receiver or broker: {role}")


def create_collector(
    host: str,
    port: int,
    token: Optional[str],
    database: str,
) -> DataCollector:
    if token is not None:
        return DataCollector(address=f"http://{host}:{port}", token=token, database=database)
    return DataCollector(host=host, port=port, database=database)


def create_payload(
    msg_type: str,
    size_bytes: int,
    text: Optional[str],
    path: Optional[str],
) -> bytes:
    match msg_type.lower():
        case "random":
            if size_bytes < 0:
                raise ValueError("MSG_SIZE must be non-negative")
            return os.urandom(size_bytes)
        case "msg":
            if text is None:
                raise ValueError("MSG_TEXT is required for MSG_TYPE=msg")
            return text.encode("utf-8")
        case "file":
            if path is None:
                raise ValueError("MSG_PATH is required for MSG_TYPE=file")
            return Path(path).read_bytes()
        case _:
            raise ValueError(f"MSG_TYPE must be random, msg or file: {msg_type}")


def send_messages(
    sender: SenderStrategy,
    payload: bytes,
    topology: Topology,
    target: str,
    priority: int,
    message_count: int,
    duration_seconds: Optional[float],
    rate: int,
    start_time_observable: Optional[StartTimeObservable] = None,
) -> None:
    if (
        rate < 0
        or (duration_seconds is None and message_count < 0)
        or (duration_seconds is not None and duration_seconds <= 0)
    ):
        raise ValueError("RATE and MSG_COUNT must be non-negative; DURATION must be positive")

    duration_ns = 0 if duration_seconds is None else int(duration_seconds * 1_000_000_000)
    interval_ns = 0 if rate == 0 else 1_000_000_000 // rate

    start_time_ms = sender.start()
    if start_time_observable is not None:
        start_time_observable.record_start_time_ms(start_time_ms)
    logger.debug("Sender started in %.3f ms", start_time_ms)

    started_at = time.perf_counter_ns()
    sent = 0
    while (
        sent < message_count
        if duration_seconds is None
        else time.perf_counter_ns() - started_at < duration_ns
    ):
        send_started_at = time.perf_counter_ns()
        match topology:
            case Topology.UNICAST:
                sender.send_unicast(payload, priority)
            case Topology.MULTICAST:
                sender.send_multicast(payload, target, priority)
            case Topology.BROADCAST:
                sender.send_broadcast(payload, priority)
            case Topology.PUBSUB:
                sender.send_topic(payload, target, priority)
        sent += 1

        wait_ns = interval_ns - (time.perf_counter_ns() - send_started_at)
        if duration_seconds is not None:
            wait_ns = min(wait_ns, duration_ns - (time.perf_counter_ns() - started_at))
        elif sent == message_count:
            break

        if wait_ns > 0:
            time.sleep(wait_ns / 1_000_000_000)

    sender.flush(10.0)


def env(name: str, default_value: Optional[str]) -> Optional[str]:
    value = os.getenv(name)
    if value is None or not value.strip():
        return default_value
    return value.strip()


def parse_bool(value: str) -> bool:
    return value.strip().lower() == "true"


def parse_size(size: str) -> int:
    """Parses sizes such as '200B', '32KB' or '1MB' (1 KB = 1024 bytes)."""
    value = size.strip().upper()
    unit = 1
    if value.endswith("KB"):
        unit = 1024
    elif value.endswith("MB"):
        unit = 1024 * 1024
    number = re.sub(r"[KM]?B$", "", value).strip()
    return int(number) * unit


def parse_duration(duration: Optional[str]) -> Optional[float]:
    """Parses durations such as '60s', '5m' or '1h' into seconds; None means not set."""
    if duration is None:
        return None
    stripped = duration.strip()
    match = _DURATION_PATTERN.match(stripped)
    if not match or not any(match.groups()):
        raise ValueError(f"Invalid DURATION format: {duration}")
    hours = float(match.group("hours") or 0.0)
    minutes = float(match.group("minutes") or 0.0)
    seconds = float(match.group("seconds") or 0.0)
    return hours * 3600.0 + minutes * 60.0 + seconds


if __name__ == "__main__":
    main()
