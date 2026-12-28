from pathlib import Path
from typing import Any, Mapping, Optional

import zmq
from communications.Strategies import EndpointConfig


EXTRA_SERVER_SECRET_KEY = "curveServerSecretKey"
EXTRA_SERVER_PUBLIC_KEY = "curveServerPublicKey"
EXTRA_CLIENT_PUBLIC_KEY = "curveClientPublicKey"
EXTRA_CLIENT_SECRET_KEY = "curveClientSecretKey"
EXTRA_CLIENT_KEYS_DIR = "curveClientKeysDir"
ZAP_DOMAIN = b"global"
_Z85_KEY_LENGTH = 40


def _require_z85_key(extra: Optional[Mapping[str, Any]], param_name: str) -> bytes:
    raw = extra.get(param_name) if extra else None
    if isinstance(raw, bytes):
        key_bytes = raw.strip()
    elif raw is not None:
        key_bytes = str(raw).strip().encode("utf-8")
    else:
        key_bytes = b""

    if len(key_bytes) != _Z85_KEY_LENGTH:
        raise ValueError(
            f"{param_name} must be a 40-character Z85 CurveZMQ key when use_encryption=True"
        )
    return key_bytes


def require_client_keys_dir(config: Optional[EndpointConfig]) -> str:
    extra = config.extra_params if config is not None else None
    raw = extra.get(EXTRA_CLIENT_KEYS_DIR) if extra else None
    keys_dir = str(raw).strip() if raw is not None else ""
    if not keys_dir:
        raise ValueError(
            f"{EXTRA_CLIENT_KEYS_DIR} is required for ZeroMQ ZAP client authentication when use_encryption=True"
        )
    if not Path(keys_dir).is_dir():
        raise ValueError(
            f"{EXTRA_CLIENT_KEYS_DIR} does not exist or is not a directory: {keys_dir}"
        )
    return keys_dir


def configureBindSocket(socket: zmq.Socket, config: EndpointConfig) -> None:
    if config is None or not config.use_encryption:
        return

    secret_key = _require_z85_key(config.extra_params, EXTRA_SERVER_SECRET_KEY)

    socket.zap_domain = ZAP_DOMAIN
    socket.curve_server = True
    socket.curve_secretkey = secret_key


def configureConnectSocket(socket: zmq.Socket, config: EndpointConfig) -> None:
    if config is None or not config.use_encryption:
        return

    server_public_key = _require_z85_key(config.extra_params, EXTRA_SERVER_PUBLIC_KEY)
    client_public_key = _require_z85_key(config.extra_params, EXTRA_CLIENT_PUBLIC_KEY)
    client_secret_key = _require_z85_key(config.extra_params, EXTRA_CLIENT_SECRET_KEY)

    socket.curve_serverkey = server_public_key
    socket.curve_publickey = client_public_key
    socket.curve_secretkey = client_secret_key
