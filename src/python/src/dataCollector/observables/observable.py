from abc import ABC, abstractmethod

from ..observer import Observer


class Observable(ABC):
    """Contract for telemetry producers that notify registered observers."""

    @abstractmethod
    def add_observer(self, observer: Observer) -> None:
        pass

    @abstractmethod
    def remove_observer(self, observer: Observer) -> None:
        pass
