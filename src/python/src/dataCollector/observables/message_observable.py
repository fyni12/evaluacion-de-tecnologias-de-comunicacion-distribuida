from typing import Mapping, Optional

from communications.Strategies import MessageEnvelope

from .abstract_observable import AbstractObservable


class MessageObservable(AbstractObservable):
    """
    Event-driven observable that emits an InfluxDB Line Protocol record
    whenever a message is sent or received.
    """

    DEFAULT_TYPE = "messages"
    DEFAULT_MEASUREMENT = "messages"
    DIRECTION_SENT = "sent"
    DIRECTION_RECEIVED = "received"

    def __init__(
        self,
        equipment: str,
        measurement: str = DEFAULT_MEASUREMENT,
        extra_tags: Optional[Mapping[str, str]] = None,
        *,
        type_name: str = DEFAULT_TYPE,
    ) -> None:
        super().__init__(equipment, type_name, measurement, extra_tags)

    def record_sent(self, envelope: MessageEnvelope) -> None:
        if envelope is None:
            raise ValueError("envelope must not be None")
        payload_bytes = len(envelope.payload) if envelope.payload is not None else 0
        self.record_sent_fields(
            seq_id=envelope.seq_id,
            payload_bytes=payload_bytes,
            sent_timestamp_ns=envelope.timestamp_ns,
            priority=envelope.priority,
        )

    def record_sent_fields(
        self,
        seq_id: int,
        payload_bytes: int,
        sent_timestamp_ns: int,
        priority: int,
    ) -> None:
        fields = {
            "seq_id": seq_id,
            "payload_bytes": payload_bytes,
            "sent_timestamp_ns": sent_timestamp_ns,
            "priority": priority,
        }
        record = self._format_line_protocol({"direction": self.DIRECTION_SENT}, fields)
        self._notify_observers(record)

    def record_received(
        self,
        envelope: MessageEnvelope,
        received_timestamp_ns: Optional[int] = None,
    ) -> None:
        if envelope is None:
            raise ValueError("envelope must not be None")
        ts_ns = self._current_epoch_ns() if received_timestamp_ns is None else received_timestamp_ns
        payload_bytes = len(envelope.payload) if envelope.payload is not None else 0
        self.record_received_fields(
            seq_id=envelope.seq_id,
            payload_bytes=payload_bytes,
            sent_timestamp_ns=envelope.timestamp_ns,
            priority=envelope.priority,
            received_timestamp_ns=ts_ns,
        )

    def record_received_fields(
        self,
        seq_id: int,
        payload_bytes: int,
        sent_timestamp_ns: int,
        priority: int,
        received_timestamp_ns: int,
    ) -> None:
        latency_ns: Optional[int] = (
            received_timestamp_ns - sent_timestamp_ns
            if sent_timestamp_ns > 0 and received_timestamp_ns >= sent_timestamp_ns
            else None
        )
        fields = {
            "seq_id": seq_id,
            "payload_bytes": payload_bytes,
            "sent_timestamp_ns": sent_timestamp_ns,
            "priority": priority,
            "latency_ns": latency_ns,
        }
        record = self._format_line_protocol(
            {"direction": self.DIRECTION_RECEIVED},
            fields,
            timestamp_ns=received_timestamp_ns,
        )
        self._notify_observers(record)
