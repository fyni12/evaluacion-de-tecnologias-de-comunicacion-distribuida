from collections import deque
import threading
import time
from typing import Deque, List, Optional, Protocol

from influxdb_client_3 import InfluxDBClient3

from .observer import Observer


class _RecordWriter(Protocol):
    """Internal protocol matching the minimal InfluxDB client contract."""

    def write_records(self, records: List[str]) -> None: ...

    def close(self) -> None: ...


class _InfluxV3ClientAdapter:
    """Adapter around the official influxdb3-python InfluxDBClient3."""

    def __init__(self, address: str, token: Optional[str], database: str) -> None:
        self._client = InfluxDBClient3(host=address, token=token, database=database)

    def write_records(self, records: List[str]) -> None:
        self._client.write(record="\n".join(records), write_precision="ns")

    def close(self) -> None:
        self._client.close()


class DataCollector(Observer):
    """
    Buffers up to 10,000 line protocol records and writes batches of up to
    1,000 records on a dedicated daemon thread. Partial batches are flushed
    after one second. Call close() (or use a with-statement) to flush pending
    records and release the client. Failed writes are not retried automatically.
    """

    BATCH_MAX_SIZE = 1000
    MAX_PENDING_RECORDS = 10000
    FLUSH_INTERVAL_SECONDS = 1.0

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        database: Optional[str] = None,
        *,
        address: Optional[str] = None,
        token: Optional[str] = None,
        db_client: Optional[_RecordWriter] = None,
    ) -> None:
        if db_client is not None:
            self._db_client: _RecordWriter = db_client
        else:
            if not database:
                raise ValueError("database must not be None or empty")
            if address is None:
                if not host or port is None:
                    raise ValueError("Provide either db_client, address, or both host and port")
                address = f"http://{host}:{port}"
            self._db_client = _InfluxV3ClientAdapter(address=address, token=token, database=database)

        self._condition = threading.Condition()
        self._pending: Deque[str] = deque()
        self._failed_batch: List[str] = []
        self._write_failure: Optional[BaseException] = None
        self._closing = False
        self._client_closed = False
        self._close_lock = threading.Lock()

        self._worker = threading.Thread(
            target=self._write_loop,
            name="influx-data-collector",
            daemon=True,
        )
        self._worker.start()

    def __enter__(self) -> "DataCollector":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def on_change(self, data: str) -> None:
        """
        Queues one line protocol record; InfluxDB validates its full syntax.
        Raises if the collector is closed, has failed, or its queue is full.
        """
        if data is None:
            raise ValueError("data must not be None")
        if not data.strip() or "\n" in data or "\r" in data:
            raise ValueError("Expected one non-empty line protocol record")

        with self._condition:
            if self._write_failure is not None:
                raise RuntimeError("InfluxDB write failed") from self._write_failure
            if self._closing:
                raise RuntimeError("Data collector is closed")
            if len(self._pending) >= self.MAX_PENDING_RECORDS:
                raise RuntimeError("Data collector queue is full")
            self._pending.append(data)
            self._condition.notify_all()

    def _write_loop(self) -> None:
        while True:
            batch = self._next_batch()
            if not batch:
                return
            try:
                self._db_client.write_records(batch)
            except BaseException as failure:
                with self._condition:
                    self._failed_batch = batch
                    self._write_failure = failure
                    self._condition.notify_all()
                return

    def _next_batch(self) -> List[str]:
        with self._condition:
            while not self._pending and not self._closing:
                self._condition.wait()
            if not self._pending:
                return []

            deadline = time.monotonic() + self.FLUSH_INTERVAL_SECONDS
            while len(self._pending) < self.BATCH_MAX_SIZE and not self._closing:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._condition.wait(timeout=remaining)

            batch_size = min(len(self._pending), self.BATCH_MAX_SIZE)
            return [self._pending.popleft() for _ in range(batch_size)]

    def close(self) -> None:
        """Flushes pending records, stops the worker thread, and closes the client."""
        with self._close_lock:
            if self._client_closed:
                return

            with self._condition:
                self._closing = True
                self._condition.notify_all()

            self._worker.join()

            close_failure: Optional[Exception] = None
            try:
                self._db_client.close()
            except Exception as failure:
                close_failure = failure

            self._client_closed = True

            if self._write_failure is not None:
                raise RuntimeError("InfluxDB write failed") from self._write_failure
            if close_failure is not None:
                raise close_failure

    def get_unconfirmed_records(self) -> List[str]:
        """
        Returns records not confirmed as written after close().
        The failed batch may have been accepted by the server before the failure.
        """
        with self._close_lock:
            if not self._client_closed:
                raise RuntimeError("Close the collector before retrieving unconfirmed records")
            with self._condition:
                return list(self._failed_batch) + list(self._pending)
