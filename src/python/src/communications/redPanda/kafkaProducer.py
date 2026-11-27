from typing import Optional, Set
from confluent_kafka import Producer
import socket
import logging
import time
from communications.Strategies import (
    Capability,
    EndpointConfig,
    SenderStrategy,
    TransmissionMode,
    Reliability
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)

class KafkaProducer(SenderStrategy):

    '''No se garantiza la entrega de los mensajes, pero es significativamente mas rapido'''

    _broadcastTopic = "comms.broadcast";
    _multicastTopic = "comms.multicast.";
    
    def __init__(self,config:EndpointConfig):
        super().__init__(config)

        self.producer:Optional[Producer]=None

        
    @property
    def capabilities(self) -> Set[Capability]:
        return {
            Capability.PUBSUB,
            Capability.BROADCAST,
            Capability.MULTICAST,
            Capability.STREAMING,
            Capability.PERSISTENCE,
            Capability.NATIVE_ENCRYPTION,
            Capability.QOS_TTL

        }
        
    def start(self) -> float:
        start_ns = time.perf_counter_ns()

        conf = {
            "bootstrap.servers": f"{self.config.host}:{self.config.port}",
            "client.id": socket.gethostname(),
            "message.max.bytes": 16 * 1024 * 1024,
            "acks": "all" if self.config.reliable!=Reliability.NONE else 0,
        }

        if self.config.use_encryption:
            conf["security.protocol"] = "SSL"
            if self.config.ca_path:
                conf["ssl.ca.location"] = self.config.ca_path
            if self.config.cert_path:
                conf["ssl.certificate.location"] = self.config.cert_path
            if self.config.key_path:
                conf["ssl.key.location"] = self.config.key_path

        conf.update(self.config.extra_params)

        self.producer = Producer(conf)

        self.producer.list_topics(timeout=5.0) #fuerza que se produzca una conexion

        elapsed_ns = time.perf_counter_ns() - start_ns
        logging.info("Produccer iniciado")
        return elapsed_ns / 1_000_000.0

    def _callback(self, err, msg):
        if err is not None:
            key = msg.key() if msg is not None else None
            topic = msg.topic() if msg is not None else "desconocido"
            logging.warning(
                "Mensaje perdido en topic=%s | key=%s | err=%s",
                topic,
                key,
                err,
            )
        elif logging.getLogger().isEnabledFor(logging.DEBUG):
            logging.debug(
                "Mensaje entregado: topic=%s [part=%d] @ offset=%d",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )


    def send_unicast(self, payload, priority = 0):
        raise NotImplementedError("Kafka es pubsub y no soporta unicast nativo")
    
    def send_multicast(self, payload, group, priority = 0):
                self._send_to_topic(payload=payload, topic=self._multicastTopic+group, priority=priority)

    def send_broadcast(self, payload, priority = 0):
        self._send_to_topic(payload=payload, topic=self._broadcastTopic, priority=priority)


    
    def send_topic(self, payload: bytes, topic: str, priority: int = 0) -> None:
        self._send_to_topic(payload=payload, topic=topic, priority=priority)
            

    def _send_to_topic(self, payload: bytes, topic: str, priority: int = 0):
        if self.producer is None:
            raise RuntimeError("El productor no está iniciado. Llama a start() primero.")
        
        packet = self._wrap(payload=payload, priority=priority)

        try:
            self.producer.produce(topic=topic, value=packet, key=None, callback=self._callback)
        except BufferError:
            logging.warning("Cola interna llena, vaciando y volviendo a intentar...")
            self.producer.poll(0.1)
            self.producer.produce(topic=topic, value=packet, key=None, callback=self._callback)

        if self.config.mode == TransmissionMode.UNARY:
            self.flush(timeout=5.0)
        else:
            self.producer.poll(0)  

    

    

    def flush(self, timeout: float = 5.0) -> None:
        if self.producer is None:
            raise RuntimeError("El productor no está iniciado. Llama a start() primero.")
        
        pendientes = self.producer.flush(timeout=timeout)
        if pendientes > 0:
            logging.warning("flush() agotó el timeout (%.1fs) con %d mensajes sin confirmar.", timeout, pendientes)


    def close(self):
        self.producer.flush(timeout=5.0)
        self.producer=None

    
    

     
        