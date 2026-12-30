import logging
import math
import threading
import time
from typing import Any, Dict, Mapping, Optional

from ..observer import Observer
from .observable import Observable

logger = logging.getLogger(__name__)


class AbstractObservable(Observable):
    """
    Base Observable providing thread-safe observer management, common metadata
    (equipment, type, measurement, optional extra tags), and InfluxDB Line
    Protocol formatting with explicit nanosecond timestamps.
    """

    def __init__(
        self,
        equipment: str,
        type_name: str,
        measurement: str,
        extra_tags: Optional[Mapping[str, str]] = None,
    ) -> None:
        self._equipment = self._require_non_blank(equipment, "equipment")
        self._type = self._require_non_blank(type_name, "type")
        self._measurement = self._require_non_blank(measurement, "measurement")

        validated_tags: Dict[str, str] = {}
        if extra_tags:
            for key, value in extra_tags.items():
                k = self._require_non_blank(key, "extra_tags key")
                v = self._require_non_blank(value, f"extra_tags value for {k}")
                validated_tags[k] = v
        self._extra_tags: Dict[str, str] = validated_tags

        self._observers_lock = threading.Lock()
        self._observers: list[Observer] = []

    @property
    def equipment(self) -> str:
        return self._equipment

    @property
    def type(self) -> str:
        return self._type

    @property
    def measurement(self) -> str:
        return self._measurement

    @property
    def extra_tags(self) -> Dict[str, str]:
        return dict(self._extra_tags)

    def add_observer(self, observer: Observer) -> None:
        if observer is None:
            raise ValueError("observer must not be None")
        with self._observers_lock:
            self._observers.append(observer)

    def remove_observer(self, observer: Observer) -> None:
        if observer is None:
            return
        with self._observers_lock:
            try:
                self._observers.remove(observer)
            except ValueError:
                pass

    def _notify_observers(self, record: Optional[str]) -> None:
        if not record or not record.strip():
            return
        with self._observers_lock:
            snapshot = list(self._observers)
        for observer in snapshot:
            try:
                observer.on_change(record)
            except Exception:
                logger.exception(
                    "Failed to notify observer %s for measurement '%s' (type='%s', equipment='%s')",
                    type(observer).__name__,
                    self._measurement,
                    self._type,
                    self._equipment,
                )

    def _format_line_protocol(
        self,
        additional_tags: Optional[Mapping[str, str]],
        fields: Mapping[str, Any],
        timestamp_ns: Optional[int] = None,
    ) -> Optional[str]:
        """
        Formats one InfluxDB Line Protocol record. Fields with None values or
        non-finite floats are omitted so InfluxDB stores them as NULL.
        Returns None if no valid fields remain.
        """
        if not fields:
            return None

        ts_ns = self._current_epoch_ns() if timestamp_ns is None else timestamp_ns
        field_parts: list[str] = []
        for key, value in fields.items():
            if not key or not key.strip() or value is None:
                continue
            formatted = self.format_field_value(value)
            if formatted is None:
                continue
            field_parts.append(f"{self.escape_tag_or_field_key(key)}={formatted}")

        if not field_parts:
            return None

        tags: Dict[str, str] = {
            "equipment": self._equipment,
            "type": self._type,
        }
        tags.update(self._extra_tags)
        if additional_tags:
            for key, value in additional_tags.items():
                if key and key.strip() and value and value.strip():
                    tags[key] = value

        tag_parts = [
            f"{self.escape_tag_or_field_key(k)}={self.escape_tag_value(v)}"
            for k, v in tags.items()
        ]
        measurement_part = self.escape_measurement(self._measurement)
        return f"{measurement_part},{','.join(tag_parts)} {','.join(field_parts)} {ts_ns}"

    @staticmethod
    def _current_epoch_ns() -> int:
        return time.time_ns()

    @staticmethod
    def _require_non_blank(value: Optional[str], name: str) -> str:
        if value is None or not value.strip():
            raise ValueError(f"{name} must not be None or blank")
        return value

    @classmethod
    def format_field_value(cls, value: Any) -> Optional[str]:
        # bool is a subclass of int in Python, so check bool first.
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, int):
            return f"{value}i"
        if isinstance(value, float):
            if not math.isfinite(value):
                return None
            return repr(value)
        if isinstance(value, str):
            return f'"{cls.escape_field_string(value)}"'
        return f'"{cls.escape_field_string(str(value))}"'

    @staticmethod
    def escape_measurement(value: str) -> str:
        return (
            value.replace("\\", "\\\\")
            .replace(",", "\\,")
            .replace(" ", "\\ ")
            .replace("\n", "")
            .replace("\r", "")
        )

    @staticmethod
    def escape_tag_or_field_key(value: str) -> str:
        return (
            value.replace("\\", "\\\\")
            .replace(",", "\\,")
            .replace("=", "\\=")
            .replace(" ", "\\ ")
            .replace("\n", "")
            .replace("\r", "")
        )

    @classmethod
    def escape_tag_value(cls, value: str) -> str:
        return cls.escape_tag_or_field_key(value)

    @staticmethod
    def escape_field_string(value: str) -> str:
        return (
            value.replace("\\", "\\\\")
            .replace('"', '\\"')
            .replace("\n", " ")
            .replace("\r", " ")
        )
