from abc import ABC, abstractmethod


class Broker(ABC):
    """Common lifecycle of the brokers implemented in this project."""

    @abstractmethod
    def start(self) -> None:
        """Starts the broker."""

    @abstractmethod
    def close(self) -> None:
        """Stops the broker and releases its resources."""

    def __enter__(self) -> "Broker":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
