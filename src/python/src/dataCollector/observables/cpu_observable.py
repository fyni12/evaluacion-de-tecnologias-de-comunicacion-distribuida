from dataclasses import dataclass
import math
from typing import Callable, Mapping, Optional

from .abstract_periodic_observable import AbstractPeriodicObservable


@dataclass(frozen=True)
class CpuSnapshot:
    usage_pct: Optional[float]
    cores: int


CpuSnapshotProvider = Callable[[], Optional[CpuSnapshot]]


def _create_psutil_cpu_provider() -> CpuSnapshotProvider:
    import psutil

    cores = psutil.cpu_count(logical=True) or 0
    # Prime psutil's internal delta counter; the first call is always discarded.
    psutil.cpu_percent(interval=None)
    primed = [False]

    def read() -> CpuSnapshot:
        load = psutil.cpu_percent(interval=None)
        if not primed[0]:
            primed[0] = True
            return CpuSnapshot(usage_pct=None, cores=cores)
        usage_pct = float(load) if math.isfinite(load) and load >= 0.0 else None
        return CpuSnapshot(usage_pct=usage_pct, cores=cores)

    return read


class CpuObservable(AbstractPeriodicObservable):
    """
    Periodically measures host/container CPU utilization percentage and logical
    core count using psutil, emitting InfluxDB Line Protocol records.
    """

    DEFAULT_TYPE = "cpu"
    DEFAULT_MEASUREMENT = "cpu"
    DEFAULT_INTERVAL_MILLIS = 1000

    def __init__(
        self,
        equipment: str,
        measurement: str = DEFAULT_MEASUREMENT,
        interval_millis: int = DEFAULT_INTERVAL_MILLIS,
        extra_tags: Optional[Mapping[str, str]] = None,
        *,
        type_name: str = DEFAULT_TYPE,
        snapshot_provider: Optional[CpuSnapshotProvider] = None,
    ) -> None:
        super().__init__(equipment, type_name, measurement, extra_tags, interval_millis)
        self._snapshot_provider: CpuSnapshotProvider = (
            snapshot_provider if snapshot_provider is not None else _create_psutil_cpu_provider()
        )

    def sample(self) -> None:
        snapshot = self._snapshot_provider()
        if snapshot is None:
            return
        fields = {
            "usage_pct": snapshot.usage_pct,
            "cores": snapshot.cores,
        }
        record = self._format_line_protocol({}, fields)
        self._notify_observers(record)
