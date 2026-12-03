import zmq
from communications.Strategies import EndpointConfig


DEFAULT_SERVER_PUBLIC_KEY = r"<@!4x[d84-Vcnf/&YqZ7{TrH8]6Bu=6[%^uw6>/F"
DEFAULT_SERVER_SECRET_KEY = r"z*TA6FG}1ciGb27>ER>fJsC@tR0a]6q4Hq.?6GW?"


def configureBindSocket(socket:zmq.Socket, config:EndpointConfig)->None:
    if config==None or not config.use_encryption:
        return

    secretKey = config.extra_params.get("curveServerSecretKey") or DEFAULT_SERVER_SECRET_KEY

    socket.curve_server = True
    socket.curve_secretKey=secretKey.encode("utf-8")

def configureConnectSocket(socket: zmq.Socket, config: EndpointConfig) -> None:
    if config is None or not config.use_encryption:
        return

    server_public_key = config.extra_params.get("curveServerPublicKey") or DEFAULT_SERVER_PUBLIC_KEY

    client_public_key, client_secret_key = zmq.curve_keypair()

    socket.curve_serverkey = server_public_key.encode("utf-8")
    socket.curve_publickey = client_public_key
    socket.curve_secretkey = client_secret_key
