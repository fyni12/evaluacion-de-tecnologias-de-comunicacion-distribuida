from dataclasses import dataclass
import logging
import socket
import time
from typing import Callable, Dict, Mapping, Optional

from .abstract_periodic_observable import AbstractPeriodicObservable

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class NetworkCounters:
    interface_name: str
    bytes_recv: int
    bytes_sent: int
    speed_bps: int
    timestamp_ns: int


NetworkSnapshotProvider = Callable[[], Optional[NetworkCounters]]


def _is_loopback(iface_name: str, addrs_map: dict) -> bool:
    lower = iface_name.lower()
    if lower == "lo" or "loopback" in lower:
        return True
    for addr in addrs_map.get(iface_name, ()):
        if addr.family == socket.AF_INET and addr.address.startswith("127."):
            return True
        if addr.family == socket.AF_INET6 and addr.address == "::1":
            return True
    return False


def select_interface(
    interfaces: list[str],
    stats_map: dict,
    addrs_map: dict,
    interface_name: Optional[str],
) -> Optional[str]:
    if not interfaces:
        return None
    if interface_name and interface_name.strip():
        return interface_name if interface_name in interfaces else None
    for iface in interfaces:
        stat = stats_map.get(iface)
        is_up = bool(stat.isup) if stat is not None else False
        if not _is_loopback(iface, addrs_map) and is_up:
            return iface
    for iface in interfaces:
        if not _is_loopback(iface, addrs_map):
            return iface
    return interfaces[0]


def _create_psutil_network_provider(interface_name: Optional[str]) -> NetworkSnapshotProvider:
    import psutil

    counters_map = psutil.net_io_counters(pernic=True)
    stats_map = psutil.net_if_stats()
    addrs_map = psutil.net_if_addrs()
    selected = select_interface(list(counters_map.keys()), stats_map, addrs_map, interface_name)
    if selected is None:
        logger.warning("No suitable network interface found for name='%s'", interface_name)
        return lambda: None

    def read() -> Optional[NetworkCounters]:
        current_counters = psutil.net_io_counters(pernic=True).get(selected)
        if current_counters is None:
            return None
        stat = psutil.net_if_stats().get(selected)
        speed_mbps = int(stat.speed) if stat is not None else 0
        speed_bps = speed_mbps * 1_000_000 if speed_mbps > 0 else 0
        return NetworkCounters(
            interface_name=selected,
            bytes_recv=int(current_counters.bytes_recv),
            bytes_sent=int(current_counters.bytes_sent),
            speed_bps=speed_bps,
            timestamp_ns=time.monotonic_ns(),
        )

    return read


class NetworkObservable(AbstractPeriodicObservable):
    """
    Periodically measures network throughput (bps) and percentage utilization
    for a selected interface using psutil. If link speed cannot be determined
    (speed_bps <= 0), percentage fields are omitted so InfluxDB stores them as NULL.
    """

    DEFAULT_TYPE = "network"
    DEFAULT_MEASUREMENT = "network"
    DEFAULT_INTERVAL_MILLIS = 1000

    def __init__(
        self,
        equipment: str,
        measurement: str = DEFAULT_MEASUREMENT,
        interval_millis: int = DEFAULT_INTERVAL_MILLIS,
        interface_name: Optional[str] = None,
        extra_tags: Optional[Mapping[str, str]] = None,
        *,
        type_name: str = DEFAULT_TYPE,
        counters_provider: Optional[NetworkSnapshotProvider] = None,
    ) -> None:
        super().__init__(equipment, type_name, measurement, extra_tags, interval_millis)
        self._counters_provider: NetworkSnapshotProvider = (
            counters_provider
            if counters_provider is not None
            else _create_psutil_network_provider(interface_name)
        )
        self._previous_counters: Optional[NetworkCounters] = None

    def sample(self) -> None:
        current = self._counters_provider()
        if current is None:
            return

        prev = self._previous_counters
        if (
            prev is None
            or current.timestamp_ns <= prev.timestamp_ns
            or current.bytes_recv < prev.bytes_recv
            or current.bytes_sent < prev.bytes_sent
        ):
            self._previous_counters = current
            return

        elapsed_seconds = (current.timestamp_ns - prev.timestamp_ns) / 1_000_000_000.0
        rx_bps = ((current.bytes_recv - prev.bytes_recv) * 8.0) / elapsed_seconds
        tx_bps = ((current.bytes_sent - prev.bytes_sent) * 8.0) / elapsed_seconds
        self._previous_counters = current

        fields: Dict[str, Optional[float]] = {
            "rx_bps": rx_bps,
            "tx_bps": tx_bps,
        }
        if current.speed_bps > 0:
            speed = float(current.speed_bps)
            fields["rx_pct"] = (rx_bps * 100.0) / speed
            fields["tx_pct"] = (tx_bps * 100.0) / speed
            fields["total_pct"] = ((rx_bps + tx_bps) * 100.0) / speed
        else:
            fields["rx_pct"] = None
            fields["tx_pct"] = None
            fields["total_pct"] = None

        additional_tags = (
            {"interface": current.interface_name}
            if current.interface_name and current.interface_name.strip()
            else {}
        )
        record = self._format_line_protocol(additional_tags, fields)
        self._notify_observers(record)
