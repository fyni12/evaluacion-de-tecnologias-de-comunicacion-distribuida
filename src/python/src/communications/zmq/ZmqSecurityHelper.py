import zmq
from communications.Strategies import EndpointConfig


# Par de claves Z85 (40 caracteres) compartido con ZmqSecurityHelper.java para interoperabilidad
DEFAULT_SERVER_PUBLIC_KEY = r"Yne@$w-vo<fVvi]a<NY6T1ed:M$fCG*[IaLV{hID"
DEFAULT_SERVER_SECRET_KEY = r"D:)Q[IlAW!ahhC2ac:9*A}h:p?([4%wOTJ%JR%cs"


def _to_key_bytes(key: str | bytes) -> bytes:
    return key if isinstance(key, bytes) else key.encode("utf-8")


def configureBindSocket(socket:zmq.Socket, config:EndpointConfig)->None:
    if config is None or not config.use_encryption:
        return

    secretKey = config.extra_params.get("curveServerSecretKey") or DEFAULT_SERVER_SECRET_KEY

    socket.curve_server = True
    socket.curve_secretkey = _to_key_bytes(secretKey)

def configureConnectSocket(socket: zmq.Socket, config: EndpointConfig) -> None:
    if config is None or not config.use_encryption:
        return

    server_public_key = config.extra_params.get("curveServerPublicKey") or DEFAULT_SERVER_PUBLIC_KEY

    client_public_key, client_secret_key = zmq.curve_keypair()

    socket.curve_serverkey = _to_key_bytes(server_public_key)
    socket.curve_publickey = client_public_key
    socket.curve_secretkey = client_secret_key
