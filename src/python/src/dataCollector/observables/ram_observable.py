from dataclasses import dataclass
from typing import Callable, Mapping, Optional

from .abstract_periodic_observable import AbstractPeriodicObservable


@dataclass(frozen=True)
class RamSnapshot:
    usage_pct: Optional[float]
    used_bytes: Optional[int]
    total_bytes: Optional[int]
    available_bytes: Optional[int]


RamSnapshotProvider = Callable[[], Optional[RamSnapshot]]


def _create_psutil_ram_provider() -> RamSnapshotProvider:
    import psutil

    def read() -> RamSnapshot:
        mem = psutil.virtual_memory()
        total = int(mem.total)
        available = int(mem.available)
        if total <= 0:
            return RamSnapshot(usage_pct=None, used_bytes=None, total_bytes=None, available_bytes=None)
        used = max(0, total - available)
        usage_pct = (used * 100.0) / total
        return RamSnapshot(
            usage_pct=usage_pct,
            used_bytes=used,
            total_bytes=total,
            available_bytes=available,
        )

    return read


class RamObservable(AbstractPeriodicObservable):
    """
    Periodically measures host/container RAM utilization using psutil, emitting
    usage_pct, used_bytes, total_bytes, and available_bytes.
    """

    DEFAULT_TYPE = "ram"
    DEFAULT_MEASUREMENT = "ram"
    DEFAULT_INTERVAL_MILLIS = 1000

    def __init__(
        self,
        equipment: str,
        measurement: str = DEFAULT_MEASUREMENT,
        interval_millis: int = DEFAULT_INTERVAL_MILLIS,
        extra_tags: Optional[Mapping[str, str]] = None,
        *,
        type_name: str = DEFAULT_TYPE,
        snapshot_provider: Optional[RamSnapshotProvider] = None,
    ) -> None:
        super().__init__(equipment, type_name, measurement, extra_tags, interval_millis)
        self._snapshot_provider: RamSnapshotProvider = (
            snapshot_provider if snapshot_provider is not None else _create_psutil_ram_provider()
        )

    def sample(self) -> None:
        snapshot = self._snapshot_provider()
        if snapshot is None:
            return
        fields = {
            "usage_pct": snapshot.usage_pct,
            "used_bytes": snapshot.used_bytes,
            "total_bytes": snapshot.total_bytes,
            "available_bytes": snapshot.available_bytes,
        }
        record = self._format_line_protocol({}, fields)
        self._notify_observers(record)
