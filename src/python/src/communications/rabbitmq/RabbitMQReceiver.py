from datetime import timedelta
import logging
import threading
import uuid

from typing import Callable, Optional

from rabbitmq_amqp_python_client import (
    AmqpUri,
    Connection,
    Environment,
    ExchangeSpecification,
    ExchangeType,
    PosixClientCert,
    PosixSslConfigurationContext,
    Consumer,
    RecoveryConfiguration,
    ClassicQueueSpecification,
    Management,
    ExchangeToQueueBindingSpecification,
    AddressHelper, 
    AMQPMessagingHandler,
    Event
    
)

logger = logging.getLogger(__name__)

from communications.Strategies import (
    Topology,
    EndpointConfig,
    MessageEnvelope,
    ReceiverStrategy,
)



class _ReceiverHandler(AMQPMessagingHandler):
    def __init__(self, on_message):
        super().__init__()
        self._on_message = on_message

    def on_amqp_message(self, event: Event) -> None:
        try:
            body = bytes(event.message.body)
            envelope = MessageEnvelope.unpack(body)
            if self._on_message is not None:
                self._on_message(envelope)
            self.delivery_context.accept(event)
        except Exception as e:
            logger.error("Error procesando el mensaje: %s", e, exc_info=True)
            self.delivery_context.discard(event)
    

class RabbitMQReceiver(ReceiverStrategy):
    
    EXCHANGE_NAME = "PUBSUB_EXCHANGE"

    def __init__(self, config: EndpointConfig, on_message: Callable[[MessageEnvelope], None]) -> None:
        super().__init__(config=config, on_message=on_message)
        self.environment: Optional[Environment] = None
        self.connection: Optional[Connection] = None
        self.consumer: Optional[Consumer] = None
        self._consumer_thread: Optional[threading.Thread] = None

    def _do_start(self, topology: Topology, topic_or_group: Optional[str] = None) -> None:
        logger.info("Starting rabbitMQ receiver...")
        is_encrypted = self.config.use_encryption
        sasl_mechanism = (
            str(self.config.extra_params.get("rabbitMQSaslMechanism", "PLAIN")).strip().upper()
        )
        use_external_sasl = is_encrypted and sasl_mechanism == "EXTERNAL"

        if use_external_sasl:
            if not self.config.cert_path or not self.config.key_path:
                raise ValueError(
                    "cert_path and key_path are required for RabbitMQ SASL EXTERNAL authentication"
                )
            uri = AmqpUri(
                schema="amqps",
                host=self.config.host,
                port=self.config.port,
            )
        else:
            raw_user = self.config.extra_params.get("rabbitMQUser")
            raw_password = self.config.extra_params.get("rabbitMQPassword")
            user = str(raw_user).strip() if raw_user is not None else ("" if is_encrypted else "guest")
            password = str(raw_password) if raw_password is not None else ("" if is_encrypted else "guest")
            if is_encrypted and (not user or not password or user.lower() == "guest"):
                raise ValueError(
                    "Non-default rabbitMQUser and rabbitMQPassword (or rabbitMQSaslMechanism=EXTERNAL) are required when use_encryption=True"
                )
            scheme = "amqps" if is_encrypted else "amqp"
            uri = AmqpUri(
                schema=scheme,
                host=self.config.host,
                port=self.config.port,
                user=user,
                password=password,
            )

        ssl_context = None
        if is_encrypted:
            verify_host = (
                str(self.config.extra_params.get("rabbitMQVerifyHost", "true")).lower()
                == "true"
            )
            if not verify_host:
                raise ValueError(
                    "Disabling TLS hostname verification (rabbitMQVerifyHost=false) is not allowed"
                )

            has_cert = bool(self.config.cert_path)
            has_key = bool(self.config.key_path)
            if has_cert != has_key:
                raise ValueError("cert_path and key_path must be configured together for mTLS")

            if self.config.ca_path:
                client_cert = None
                if has_cert:
                    client_cert = PosixClientCert(
                        client_cert=self.config.cert_path,
                        client_key=self.config.key_path,
                    )
                ssl_context = PosixSslConfigurationContext(
                    ca_cert=self.config.ca_path,
                    client_cert=client_cert,
                )

        self.environment=Environment(uri=uri.to_uri(), ssl_context=ssl_context,
                    recovery_configuration=RecoveryConfiguration(
                        back_off_reconnect_interval=timedelta(seconds=10)
                    ),)

        self.connection = self.environment.connection()
        self.connection.dial()

        management = self.connection.management()
        try:
            management.declare_exchange(
                exchange_specification=ExchangeSpecification(
                    name=self.EXCHANGE_NAME,
                    is_auto_delete=False,
                    exchange_type=ExchangeType.topic,
                )
            )

            queue_name = f"receiver-{uuid.uuid4().hex}"
            queue = management.declare_queue(
                ClassicQueueSpecification(
                    name=queue_name,
                    max_priority=255,
                    is_auto_delete=True,
                    is_exclusive=True,
                    is_durable=False,
                )
            )

            self.bindQueue(topology, topic_or_group, self.EXCHANGE_NAME, queue.name, management)
            if(topology!=Topology.BROADCAST):
                self.bindQueue(Topology.BROADCAST, topic_or_group, self.EXCHANGE_NAME, queue.name, management)



            self.consumer=self.connection.consumer(destination=AddressHelper.queue_address(queue.name),
                                                   message_handler= _ReceiverHandler(on_message=self.on_message))
        finally:
            management.close()

        self._consumer_thread = threading.Thread(
            target=self._run_consumer,
            name="rabbitmq-consumer",
            daemon=True,
        )
        self._consumer_thread.start()

        logger.info("Rabbitmq receiver started");

    def _run_consumer(self) -> None:
        if self.consumer is None:
            return
        try:
            self.consumer.run()
        except Exception as exc:
            logger.error("Error en el bucle del consumidor RabbitMQ: %s", exc, exc_info=True)
        


    

    def bindQueue(self, topology:Topology, topic_or_group:str, exchange_name:str, queue_name:str, management: Management ) ->None:
        if(topology==None): raise ValueError ("Topology cant be null")

        key=""
        match(topology):
            case Topology.UNICAST:
                key= topic_or_group or "receiver-1"
            case Topology.MULTICAST:
                key=f"multicast.{topic_or_group or '#'}"
                
            case Topology.BROADCAST:
                key="broadcast.#"
                
            case Topology.PUBSUB:
                key=f"topic.{topic_or_group or "#"}"
                
            case _: return

        
        specs= ExchangeToQueueBindingSpecification(source_exchange=exchange_name, destination_queue=queue_name, binding_key= key)
        management.bind(specs)



        


    

    def _do_close(self) -> None:
        if self.consumer is not None:
            try:
                self.consumer.stop()
            except Exception as exc:
                logger.warning("Error deteniendo el consumidor RabbitMQ: %s", exc)
            if self._consumer_thread is not None and self._consumer_thread.is_alive():
                self._consumer_thread.join(timeout=4.0)
            self._consumer_thread = None

        if self.connection is not None and getattr(self.connection, "_conn", None) is not None:
            self.connection._conn.timeout = 0.2

        if self.consumer is not None:
            try:
                self.consumer.close()
            except Exception as exc:
                logger.debug("Cierre de consumer tras stop(): %s", exc)
            self.consumer = None

        if self.connection is not None:
            try:
                self.connection.close()
            except Exception as exc:
                logger.debug("Cierre de connection tras stop(): %s", exc)
            self.connection = None

        if self.environment is not None:
            try:
                self.environment.close()
            except Exception as exc:
                logger.debug("Cierre de environment tras stop(): %s", exc)
            self.environment = None

    
