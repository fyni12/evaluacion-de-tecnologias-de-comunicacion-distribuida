from abc import ABC, abstractmethod


class Observer(ABC):
    """Receives single InfluxDB Line Protocol records from observables."""

    @abstractmethod
    def on_change(self, data: str) -> None:
        """Handles one non-empty Line Protocol record."""
        pass
