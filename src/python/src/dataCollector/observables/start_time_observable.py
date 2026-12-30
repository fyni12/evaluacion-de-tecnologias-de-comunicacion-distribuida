from typing import Mapping, Optional

from .abstract_observable import AbstractObservable


class StartTimeObservable(AbstractObservable):
    """
    Event-driven observable that emits an InfluxDB Line Protocol record
    capturing a start timestamp in epoch nanoseconds.
    """

    DEFAULT_TYPE = "start_time"
    DEFAULT_MEASUREMENT = "start_time"

    def __init__(
        self,
        equipment: str,
        measurement: str = DEFAULT_MEASUREMENT,
        extra_tags: Optional[Mapping[str, str]] = None,
        *,
        type_name: str = DEFAULT_TYPE,
    ) -> None:
        super().__init__(equipment, type_name, measurement, extra_tags)

    def record_start(
        self,
        start_time_ns: Optional[int] = None,
        additional_tags: Optional[Mapping[str, str]] = None,
    ) -> None:
        ts_ns = self._current_epoch_ns() if start_time_ns is None else start_time_ns
        fields = {
            "start_time_ns": ts_ns,
        }
        record = self._format_line_protocol(
            additional_tags,
            fields,
            timestamp_ns=ts_ns,
        )
        self._notify_observers(record)

    def record_start_time_ms(
        self,
        start_time_ms: float,
        additional_tags: Optional[Mapping[str, str]] = None,
    ) -> None:
        fields = {
            "start_time_ms": start_time_ms,
        }
        record = self._format_line_protocol(additional_tags, fields)
        self._notify_observers(record)
