import logging
import os
from pathlib import Path
import time
from typing import Dict, Optional, Set

from cyclonedds.core import Listener, Policy, Qos
from cyclonedds.domain import DomainParticipant
from cyclonedds.sub import Subscriber, DataReader
from cyclonedds.qos_provider import QosProvider
from cyclonedds.topic import Topic
from cyclonedds.util import duration

from communications.Strategies import (
    Capability,
    EndpointConfig,
    MessageEnvelope,
    Reliability,
    ReceiverStrategy,
    TransmissionMode,
    Topology
)
from communications.cyclonedds.es.unileon.tfg.communications.dds import VarPackage

logger = logging.getLogger(__name__)


class CycloneDDSSubscriber(ReceiverStrategy):

    BROADCAST_PARTITION="broadcast"
    def __init__(self, config, on_message):
        super().__init__(config, on_message)
        self.domainParticipant: Optional[DomainParticipant] = None
        self.sharedTopic: Optional[Topic] = None
        self.defaultWriterQos: Optional[Qos] = None
        self.subscriber: Optional[Subscriber] = None
        self.dataReader: Optional[DataReader] = None

    def _resolve_partitions(self, topology:Topology, topicOrGroup:str)->list[str]:
        primary=self.BROADCAST_PARTITION


        match topology:
            case Topology.UNICAST:

                primary=self.config.extra_params.get("unicastName", "receiver-1")
            case Topology.MULTICAST:
                if topicOrGroup is None or not topicOrGroup.strip(): raise ValueError("topicOrGroup cant be None")
                primary=f"multicast.{topicOrGroup}"
            case Topology.PUBSUB :
                if topicOrGroup is None or not topicOrGroup.strip(): raise ValueError("topicOrGroup cant be None")
                primary=topicOrGroup
                pass

        return [primary, self.BROADCAST_PARTITION] if primary != self.BROADCAST_PARTITION else [primary]


    def _build_history_policy_from_config(self) -> Policy.History:
        extra = self.config.extra_params if self.config is not None else None
        history_kind = "KEEP_LAST"
        history_depth = 10

        if extra:
            raw_kind = extra.get("historyKind")
            if raw_kind is not None and str(raw_kind).strip():
                history_kind = str(raw_kind).strip().upper()

            raw_depth = extra.get("historyDepth")
            if raw_depth is not None:
                try:
                    parsed_depth = int(raw_depth)
                    if parsed_depth > 0:
                        history_depth = parsed_depth
                except (TypeError, ValueError):
                    logger.warning("Valor inválido para historyDepth '%s'; usando %d", raw_depth, history_depth)

        if history_kind in ("KEEP_ALL", "KEEP_ALL_HISTORY_QOS", "KEEPALL"):
            return Policy.History.KeepAll
        return Policy.History.KeepLast(history_depth)

    def _build_reader_qos_from_config(self)->Qos:
        reliability= Policy.Reliability.BestEffort
        durability = (
            Policy.Durability.TransientLocal
            if self.config is not None and self.config.persistent
            else Policy.Durability.Volatile
        )
        if self.config!=None:
            if(self.config.reliable==Reliability.AT_LEAST_ONE or self.config.reliable==Reliability.YES):
                reliability=Policy.Reliability.Reliable(max_blocking_time=duration(seconds=10))

        return Qos(reliability, durability, self._build_history_policy_from_config())

    @staticmethod
    def _to_dds_file_uri(path: str) -> str:
        if path.startswith(("file:", "data:", "pkcs11:")):
            return path
        return f"file:{path}"

    @classmethod
    def _require_security_file_uri(cls, raw_path: Optional[object], param_name: str) -> str:
        trimmed = str(raw_path).strip() if raw_path is not None else ""
        if not trimmed:
            raise ValueError(
                f"{param_name} is required for Cyclone DDS security when use_encryption=True"
            )
        if not trimmed.startswith(("data:", "pkcs11:")):
            local_path = trimmed[len("file:"):] if trimmed.startswith("file:") else trimmed
            if not Path(local_path).is_file():
                raise FileNotFoundError(
                    f"Cyclone DDS security file for {param_name} not found: {local_path}"
                )
        return cls._to_dds_file_uri(trimmed)

    def _build_participant_qos_from_config(self) -> Qos:
        if self.config is None or not self.config.use_encryption:
            return Qos()

        identity_ca = self._require_security_file_uri(self.config.ca_path, "ca_path")
        identity_cert = self._require_security_file_uri(self.config.cert_path, "cert_path")
        private_key = self._require_security_file_uri(self.config.key_path, "key_path")

        extra = self.config.extra_params or {}
        governance_uri = self._require_security_file_uri(extra.get("governancePath"), "governancePath")
        permissions_uri = self._require_security_file_uri(extra.get("permissionsPath"), "permissionsPath")
        permissions_ca_uri = self._require_security_file_uri(
            extra.get("permissionsCaPath") or self.config.ca_path, "permissionsCaPath"
        )

        if not governance_uri.endswith((".p7s", ".smime")):
            logger.warning(
                "governancePath '%s' does not have a .p7s/.smime extension; ensure it is S/MIME signed",
                governance_uri,
            )
        if not permissions_uri.endswith((".p7s", ".smime")):
            logger.warning(
                "permissionsPath '%s' does not have a .p7s/.smime extension; ensure it is S/MIME signed",
                permissions_uri,
            )

        properties = [
            Policy.Property(key="dds.sec.auth.library.path", value="dds_security_auth"),
            Policy.Property(key="dds.sec.auth.library.init", value="init_authentication"),
            Policy.Property(key="dds.sec.auth.library.finalize", value="finalize_authentication"),
            Policy.Property(key="dds.sec.auth.identity_ca", value=identity_ca),
            Policy.Property(key="dds.sec.auth.identity_certificate", value=identity_cert),
            Policy.Property(key="dds.sec.auth.private_key", value=private_key),
            Policy.Property(key="dds.sec.access.library.path", value="dds_security_ac"),
            Policy.Property(key="dds.sec.access.library.init", value="init_access_control"),
            Policy.Property(key="dds.sec.access.library.finalize", value="finalize_access_control"),
            Policy.Property(key="dds.sec.access.permissions_ca", value=permissions_ca_uri),
            Policy.Property(key="dds.sec.access.governance", value=governance_uri),
            Policy.Property(key="dds.sec.access.permissions", value=permissions_uri),
            Policy.Property(key="dds.sec.crypto.library.path", value="dds_security_crypto"),
            Policy.Property(key="dds.sec.crypto.library.init", value="init_crypto"),
            Policy.Property(key="dds.sec.crypto.library.finalize", value="finalize_crypto"),
        ]

        return Qos(*properties)
        

    def _do_start(self, topology: Topology, topic_or_group: Optional[str] = None) -> None:
        logger.info("Starting Cyclone DDS subscriber ...")
        self.domainParticipant = DomainParticipant(0, self._build_participant_qos_from_config(), None)
        self.sharedTopic = Topic(self.domainParticipant, "VarPackageTopic", VarPackage)

        partitions = self._resolve_partitions(topology=topology, topicOrGroup=topic_or_group)
        sub_qos = Qos(Policy.Partition(partitions))
        self.subscriber = Subscriber(self.domainParticipant, qos=sub_qos)

        reader_qos = self._build_reader_qos_from_config()
        on_message = self.on_message

        class _ReaderListener(Listener):
            def on_data_available(self, reader: DataReader) -> None:
                try:
                    while True:
                        samples = reader.take(N=64)
                        if not samples:
                            break
                        for sample in samples:
                            if sample is None or not getattr(sample, "data", None):
                                continue
                            envelope = MessageEnvelope.unpack(bytes(sample.data))
                            if on_message is not None:
                                on_message(envelope)
                except Exception:
                    logger.exception("Error procesando muestra recibida en CycloneDDS")

        self.dataReader = DataReader(
            self.subscriber,
            self.sharedTopic,
            qos=reader_qos,
            listener=_ReaderListener(),
        )

        logger.info("Cyclone DDS subscriber started on partitions %s", partitions)

    def _do_close(self) -> None:
        if (
            self.domainParticipant is None
            and self.subscriber is None
            and self.sharedTopic is None
            and self.dataReader is None
        ):
            return

        try:
            self.dataReader = None
            self.subscriber = None
            self.sharedTopic = None
            self.domainParticipant = None
        finally:
            self.dataReader = None
            self.subscriber = None
            self.sharedTopic = None
            self.domainParticipant = None
