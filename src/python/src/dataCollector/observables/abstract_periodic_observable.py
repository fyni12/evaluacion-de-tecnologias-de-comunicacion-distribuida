from abc import abstractmethod
import logging
import threading
import time
from typing import Mapping, Optional

from .abstract_observable import AbstractObservable

logger = logging.getLogger(__name__)


class AbstractPeriodicObservable(AbstractObservable):
    """
    Base class for observables that sample metrics periodically on a dedicated
    daemon thread. Call start() to begin scheduling and close() (or use a
    with-statement) to stop cleanly.
    """

    def __init__(
        self,
        equipment: str,
        type_name: str,
        measurement: str,
        extra_tags: Optional[Mapping[str, str]],
        interval_millis: int,
    ) -> None:
        super().__init__(equipment, type_name, measurement, extra_tags)
        if interval_millis <= 0:
            raise ValueError("interval_millis must be positive")
        self._interval_millis = interval_millis
        self._interval_seconds = interval_millis / 1000.0
        self._lifecycle_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._started = False
        self._closed = False

    @property
    def interval_millis(self) -> int:
        return self._interval_millis

    def __enter__(self) -> "AbstractPeriodicObservable":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def start(self) -> None:
        """Starts periodic sampling. Calling more than once while active is a no-op."""
        with self._lifecycle_lock:
            if self._closed:
                raise RuntimeError(f"{type(self).__name__} is already closed")
            if self._started:
                return
            thread_name = f"observable-{self.type}-{self.equipment}"
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._run_loop,
                name=thread_name,
                daemon=True,
            )
            self._started = True
            self._thread.start()
            logger.debug("Started %s with interval %d ms", thread_name, self._interval_millis)

    def _run_loop(self) -> None:
        next_tick = time.monotonic()
        while not self._stop_event.is_set():
            self._safe_sample()
            next_tick += self._interval_seconds
            wait_seconds = max(0.0, next_tick - time.monotonic())
            if self._stop_event.wait(timeout=wait_seconds):
                return

    def _safe_sample(self) -> None:
        try:
            self.sample()
        except Exception:
            logger.exception(
                "Sampling failed for %s (equipment='%s', measurement='%s')",
                self.type,
                self.equipment,
                self.measurement,
            )

    @abstractmethod
    def sample(self) -> None:
        """Collects a single measurement snapshot and notifies observers."""
        pass

    def close(self) -> None:
        """Stops periodic sampling and waits briefly for the daemon thread to exit."""
        with self._lifecycle_lock:
            if self._closed:
                return
            self._closed = True
            self._stop_event.set()
            thread = self._thread
            self._thread = None

        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=2.0)
            if thread.is_alive():
                logger.warning("Scheduler thread for observable '%s' did not terminate within 2s", self.type)
