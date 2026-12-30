import json
from typing import Dict, Optional

from communications.Strategies import EndpointConfig, Reliability


class EndpointConfigBuilder:
    """Fluent builder for EndpointConfig."""

    def __init__(self) -> None:
        self._host: str = "localhost"
        self._port: int = 0
        self._reliability: Reliability = Reliability.NONE
        self._persistent: bool = False
        self._ttl_ms: Optional[int] = None
        self._encryption: bool = False
        self._cert_path: Optional[str] = None
        self._key_path: Optional[str] = None
        self._ca_path: Optional[str] = None
        self._auth_token: Optional[str] = None
        self._extra_params: Dict[str, str] = {}

    def host(self, host: str) -> "EndpointConfigBuilder":
        self._host = host
        return self

    def port(self, port: int) -> "EndpointConfigBuilder":
        self._port = port
        return self

    def reliability(self, reliability: Reliability) -> "EndpointConfigBuilder":
        self._reliability = reliability
        return self

    def persistent(self, persistent: bool) -> "EndpointConfigBuilder":
        self._persistent = persistent
        return self

    def ttl_ms(self, ttl_ms: Optional[int]) -> "EndpointConfigBuilder":
        self._ttl_ms = ttl_ms
        return self

    def security(
        self,
        cert_path: Optional[str],
        key_path: Optional[str],
        ca_path: Optional[str],
        auth_token: Optional[str],
    ) -> "EndpointConfigBuilder":
        """Enables encryption; credentials are ignored unless this is called."""
        self._encryption = True
        self._cert_path = cert_path
        self._key_path = key_path
        self._ca_path = ca_path
        self._auth_token = auth_token
        return self

    def unicast_name(self, name: str) -> "EndpointConfigBuilder":
        """Sets the unicast receiver name under the keys read by all strategies."""
        self._extra_params["unicastName"] = name
        self._extra_params["targetId"] = name  # ZeroMQ
        return self

    def extra_params_json(self, raw_json: str) -> "EndpointConfigBuilder":
        """Adds the entries of a flat JSON object, keeping values as strings."""
        data = json.loads(raw_json)
        if not isinstance(data, dict):
            raise ValueError("EXTRA_PARAMS must be a JSON object")
        for key, value in data.items():
            self._extra_params[str(key)] = str(value)
        return self

    def build(self) -> EndpointConfig:
        return EndpointConfig(
            host=self._host,
            port=self._port,
            use_encryption=self._encryption,
            cert_path=self._cert_path,
            key_path=self._key_path,
            ca_path=self._ca_path,
            auth_token=self._auth_token,
            reliable=self._reliability,
            persistent=self._persistent,
            default_ttl_ms=self._ttl_ms,
            extra_params=dict(self._extra_params),
        )
