import os
import time
from typing import Dict, Optional, Set

from cyclonedds.core import Policy, Qos
from cyclonedds.domain import DomainParticipant
from cyclonedds.pub import DataWriter, Publisher
from cyclonedds.qos_provider import QosProvider
from cyclonedds.topic import Topic
from cyclonedds.util import duration

from communications.Strategies import (
    Capability,
    EndpointConfig,
    Reliability,
    SenderStrategy,
    TransmissionMode,
)
from communications.cyclonedds.es.unileon.tfg.communications.dds import VarPackage

class CycloneDDSPublisher (SenderStrategy):
    
        def __init__(self, config: EndpointConfig):
            super().__init__(config=config)
            self.domainParticipant: Optional[DomainParticipant] = None
            self.partitionWriters: Dict[str, DataWriter] = {}
            self.sharedTopic: Optional[Topic] = None
            self.defaultWriterQos: Optional[Qos] = None
    
        @property
        def capabilities(self) -> Set[Capability]:
            return {
                Capability.UNICAST,
                Capability.MULTICAST,
                Capability.BROADCAST,
                Capability.PUBSUB,
                Capability.STREAMING,
                Capability.NATIVE_ENCRYPTION,
                Capability.PERSISTENCE,
                Capability.QOS_TTL
                }
    
        def _do_start(self) -> None:
            self.logger.info("Starting cyclone DDS publisher ...")
            host = self.config.host if self.config is not None else None
            if host and host.strip() and os.getenv("CYCLONEDDS_URI") is None:
                self.logger.warning(
                    "Se ha configurado host '%s' en EndpointConfig, pero no se ha definido CYCLONEDDS_URI; "
                    "para unicast/peers sin multicast configure CYCLONEDDS_URI en el entorno.",
                    host,
                )
            
            self.domainParticipant = DomainParticipant(0, qos=self._build_participant_qos_from_config())
            self.sharedTopic = Topic(self.domainParticipant, "VarPackageTopic", VarPackage)
            self.defaultWriterQos = self._build_writer_qos_from_config()

            self.logger.info("cyclone DDS publisher started")

        def _get_data_writer(self, partitionName: str) -> DataWriter:
            if partitionName not in self.partitionWriters:
                return self._create_data_writer(partitionName)
            return self.partitionWriters[partitionName]

        def _wait_for_match(self, writer: DataWriter, partition_name: str, timeout: float = 2.0) -> None:
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                if writer.get_matched_subscriptions():
                    return
                time.sleep(0.005)
            self.logger.warning(
                "No se detectó ningún DataReader emparejado en la partición '%s' tras %.2f s",
                partition_name,
                timeout,
            )

        def _create_data_writer(self, pName: str)->DataWriter:
            pubQos = Qos(Policy.Partition([pName]))
            partitionPublisher = Publisher(self.domainParticipant, qos=pubQos)
            writer=DataWriter(partitionPublisher, self.sharedTopic, qos=self.defaultWriterQos)
            self._wait_for_match(writer, pName)
            self.partitionWriters[pName]=writer
            return writer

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
                        self.logger.warning("Valor inválido para historyDepth '%s'; usando %d", raw_depth, history_depth)

            if history_kind in ("KEEP_ALL", "KEEP_ALL_HISTORY_QOS", "KEEPALL"):
                return Policy.History.KeepAll
            return Policy.History.KeepLast(history_depth)

        def _build_writer_qos_from_config(self) -> Qos:
            reliability = Policy.Reliability.BestEffort
            durability = (
                Policy.Durability.TransientLocal
                if self.config is not None and self.config.persistent
                else Policy.Durability.Volatile
            )
            policies = [durability, self._build_history_policy_from_config()]

            if self.config is not None:
                if self.config.reliable in (Reliability.YES, Reliability.AT_LEAST_ONE):
                    reliability = Policy.Reliability.Reliable(max_blocking_time=duration(seconds=10))
                if self.config.default_ttl_ms is not None and self.config.default_ttl_ms > 0:
                    policies.append(
                        Policy.Lifespan(lifespan=duration(milliseconds=self.config.default_ttl_ms))
                    )

            policies.insert(0, reliability)
            return Qos(*policies)

        @staticmethod
        def _to_dds_file_uri(path: str) -> str:
            if path.startswith(("file:", "data:", "pkcs11:")):
                return path
            return f"file:{path}"

        def _build_participant_qos_from_config(self) -> Qos:
            if self.config is None or not self.config.use_encryption:
                return Qos()

            properties = [
                Policy.Property(key="dds.sec.auth.library.path", value="dds_security_auth"),
                Policy.Property(key="dds.sec.auth.library.init", value="init_authentication"),
                Policy.Property(key="dds.sec.auth.library.finalize", value="finalize_authentication"),
                Policy.Property(key="dds.sec.crypto.library.path", value="dds_security_crypto"),
                Policy.Property(key="dds.sec.crypto.library.init", value="init_crypto"),
                Policy.Property(key="dds.sec.crypto.library.finalize", value="finalize_crypto"),
            ]

            if self.config.ca_path and self.config.ca_path.strip():
                properties.append(
                    Policy.Property(
                        key="dds.sec.auth.identity_ca",
                        value=self._to_dds_file_uri(self.config.ca_path),
                    )
                )
            if self.config.cert_path and self.config.cert_path.strip():
                properties.append(
                    Policy.Property(
                        key="dds.sec.auth.identity_certificate",
                        value=self._to_dds_file_uri(self.config.cert_path),
                    )
                )
            if self.config.key_path and self.config.key_path.strip():
                properties.append(
                    Policy.Property(
                        key="dds.sec.auth.private_key",
                        value=self._to_dds_file_uri(self.config.key_path),
                    )
                )

            extra = self.config.extra_params
            if extra:
                governance = extra.get("governancePath")
                permissions = extra.get("permissionsPath")
                permissions_ca = extra.get("permissionsCaPath", self.config.ca_path)

                if governance is not None or permissions is not None:
                    properties.extend([
                        Policy.Property(key="dds.sec.access.library.path", value="dds_security_ac"),
                        Policy.Property(key="dds.sec.access.library.init", value="init_access_control"),
                        Policy.Property(key="dds.sec.access.library.finalize", value="finalize_access_control"),
                    ])
                    if permissions_ca is not None and str(permissions_ca).strip():
                        properties.append(
                            Policy.Property(
                                key="dds.sec.access.permissions_ca",
                                value=self._to_dds_file_uri(str(permissions_ca)),
                            )
                        )
                    if governance is not None and str(governance).strip():
                        properties.append(
                            Policy.Property(
                                key="dds.sec.access.governance",
                                value=self._to_dds_file_uri(str(governance)),
                            )
                        )
                    if permissions is not None and str(permissions).strip():
                        properties.append(
                            Policy.Property(
                                key="dds.sec.access.permissions",
                                value=self._to_dds_file_uri(str(permissions)),
                            )
                        )

            return Qos(*properties)

        def sendMsg(self, dest:str, payload:bytes, priority:int)->None:
            wrapped= self._wrap(payload=payload, priority=priority)
            msg=VarPackage(wrapped)
            self._get_data_writer(dest).write(msg)

        def send_unicast(self, payload: bytes, priority: int = 0) -> None:
            extra = self.config.extra_params if self.config is not None else None
            receiver = extra.get("unicastName", "receiver-1") if extra else "receiver-1"
            self.sendMsg(receiver, payload=payload, priority=priority)
            
    
        def send_multicast(self, payload: bytes, group: str, priority: int = 0) -> None:
            self.sendMsg(f"multicast.{group}", payload=payload, priority=priority)

        def send_broadcast(self, payload: bytes, priority: int = 0) -> None:
            self.sendMsg("broadcast", payload=payload, priority=priority)
    
        def send_topic(self, payload: bytes, topic: str, priority: int = 0) -> None:
            self.sendMsg(topic, payload=payload, priority=priority)
    
        def flush(self, timeout: float = 5.0) -> None:
            if self.domainParticipant is None or not self.partitionWriters:
                return

            timeout_ns = max(0, int(timeout * 1_000_000_000))
            deadline_ns = time.perf_counter_ns() + timeout_ns

            for writer in self.partitionWriters.values():
                remaining_ns = deadline_ns - time.perf_counter_ns()
                if remaining_ns <= 0:
                    self.logger.warning("El flush excedió el tiempo límite de %s segundos", timeout)
                    break
                if not writer.wait_for_acks(remaining_ns):
                    self.logger.warning("El flush excedió el tiempo límite de %s segundos", timeout)
                    break
    
        def close(self) -> None:
            if self.domainParticipant is None:
                return

            try:
                self.flush(timeout=5.0)
                is_best_effort = (
                    self.config is None
                    or self.config.reliable not in (Reliability.AT_LEAST_ONE, Reliability.YES)
                )
                if is_best_effort and self.partitionWriters:
                    time.sleep(0.01)
            finally:
                self.partitionWriters.clear()
                self.sharedTopic = None
                self.defaultWriterQos = None
                self.domainParticipant = None
    