import logging
import queue
import sys
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator, Optional

import grpc

_GRPC_DIR = str(Path(__file__).resolve().parent)
if _GRPC_DIR not in sys.path:
    sys.path.insert(0, _GRPC_DIR)

import test_pb2
import test_pb2_grpc
from communications.Strategies import MessageEnvelope

logger = logging.getLogger(__name__)


@dataclass(eq=False)
class _Subscriber:
    context: grpc.ServicerContext
    message_queue: "queue.Queue[Optional[test_pb2.VarPackageEnvelope]]" = field(
        default_factory=queue.Queue
    )
    topics: set[str] = field(default_factory=set)
    closed: bool = False


class GrpcServicerImp(test_pb2_grpc.GrpcTestServiceServicer):
    """Broker gRPC puro acorde al contrato definido en test.proto."""

    BROADCAST_DIRECTION = "broadcast"

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._topic_subscribers: dict[str, set[_Subscriber]] = {}
        self._all_subscribers: set[_Subscriber] = set()

    @classmethod
    def _is_unicast_topic(cls, topic: str) -> bool:
        return "." not in topic and topic != cls.BROADCAST_DIRECTION

    def _remove_subscriber_locked(self, subscriber: _Subscriber) -> set[str]:
        if subscriber not in self._all_subscribers:
            return set()
        self._all_subscribers.remove(subscriber)
        removed_topics = set(subscriber.topics)
        for topic in removed_topics:
            members = self._topic_subscribers.get(topic)
            if members is not None:
                members.discard(subscriber)
                if not members:
                    self._topic_subscribers.pop(topic, None)
        subscriber.topics.clear()
        subscriber.closed = True
        return removed_topics

    def _remove_subscriber(self, subscriber: _Subscriber) -> None:
        with self._lock:
            removed_topics = self._remove_subscriber_locked(subscriber)
        if removed_topics:
            subscriber.message_queue.put(None)
            logger.info("Suscriptor gRPC desconectado de topics %s", sorted(removed_topics))

    def subscribe(
        self,
        request: test_pb2.Subscription,
        context: grpc.ServicerContext,
    ) -> Iterator[test_pb2.VarPackageEnvelope]:
        raw_topics = list(request.topics)
        if not raw_topics:
            context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "Subscription must include at least one topic",
            )

        topics: list[str] = []
        seen: set[str] = set()
        for topic in raw_topics:
            if not topic or not topic.strip():
                context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    "Subscription topics must not be blank",
                )
            if topic not in seen:
                seen.add(topic)
                topics.append(topic)

        subscriber = _Subscriber(context=context, topics=set(topics))
        context.add_callback(lambda: self._remove_subscriber(subscriber))

        replaced_subscribers: list[_Subscriber] = []
        with self._lock:
            if not context.is_active():
                return

            for topic in topics:
                if self._is_unicast_topic(topic):
                    existing = self._topic_subscribers.get(topic)
                    if existing:
                        for previous in list(existing):
                            if previous is not subscriber:
                                self._remove_subscriber_locked(previous)
                                replaced_subscribers.append(previous)
                    self._topic_subscribers[topic] = {subscriber}
                else:
                    self._topic_subscribers.setdefault(topic, set()).add(subscriber)

            self._all_subscribers.add(subscriber)

        for previous in replaced_subscribers:
            previous.message_queue.put(None)
            logger.info("Previous unicast receiver replaced; closing previous stream")

        logger.info("Suscriptor gRPC conectado a topics %s", topics)

        try:
            while context.is_active() and not subscriber.closed:
                try:
                    envelope = subscriber.message_queue.get(timeout=0.5)
                except queue.Empty:
                    continue
                if envelope is None:
                    break
                yield envelope
        finally:
            self._remove_subscriber(subscriber)

    def send(
        self,
        request_iterator: Iterator[test_pb2.VarPackageEnvelope],
        context: grpc.ServicerContext,
    ) -> test_pb2.EmptyMsg:
        for request in request_iterator:
            topic = request.topic
            if not topic or not topic.strip():
                logger.warning("Mensaje sin topic válido recibido en send()")
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Topic must not be blank")

            if not request.HasField("data") or len(request.data.data) < MessageEnvelope.HEADER_SIZE:
                logger.warning("Malformed package sent to %s", topic)
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Malformed package")

            with self._lock:
                if topic == self.BROADCAST_DIRECTION:
                    recipients = list(self._all_subscribers)
                else:
                    recipients = list(self._topic_subscribers.get(topic, ()))

            if not recipients:
                context.abort(
                    grpc.StatusCode.NOT_FOUND,
                    f"Receiver '{topic}' not connected",
                )

            failed = False
            for recipient in recipients:
                if recipient.closed or not recipient.context.is_active():
                    failed = True
                    self._remove_subscriber(recipient)
                    logger.warning("Receiver for '%s' disconnected during send", topic)
                    continue
                try:
                    recipient.message_queue.put_nowait(request)
                except Exception:
                    failed = True
                    self._remove_subscriber(recipient)
                    logger.warning("Receiver for '%s' disconnected during send", topic)

            if failed:
                context.abort(
                    grpc.StatusCode.UNAVAILABLE,
                    f"One or more receivers for '{topic}' disconnected; delivery may be partial",
                )

        return test_pb2.EmptyMsg()
