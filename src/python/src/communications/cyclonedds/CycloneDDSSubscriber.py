from python.src.communications.Strategies import ReceiverStrategy


class CycloneDDSSubscriber(ReceiverStrategy):
    def _do_start(self, topology: Topology, topic_or_group: Optional[str] = None) -> None:
        pass

    def _do_close(self) -> None:
        pass
