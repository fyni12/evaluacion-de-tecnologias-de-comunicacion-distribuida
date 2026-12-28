# Carpeta Común de Seguridad (`security/`)

Esta carpeta centraliza **todos los certificados, claves y políticas de seguridad** que usan las 6 tecnologías del TFG, para que **no tengas que generar un certificado distinto para cada tecnología**.

> **Seguridad en Git:** El archivo `security/.gitignore` ignora automáticamente todas las claves y certificados generados (`.pem`, `.key`, `.key_secret`, `.p7s`, etc.) para que nunca los subas por accidente al repositorio. Solo se guardan en Git estos tutoriales (`README.md`).

---

## Estructura de carpetas

```text
security/
├── README.md                    ← Estás aquí (índice y mapa de uso)
├── pki/                         ← Certificados X.509 COMPARTIDOS por 5 tecnologías
│   ├── README.md                ← Visión general de la PKI y consejos para Windows
│   ├── ca/                      ← Autoridad Certificadora raíz (ca.pem, ca.key)
│   │   └── README.md
│   ├── server/                  ← Certificado compartido de servidores/brokers (server.pem, server.key)
│   │   └── README.md
│   └── client/                  ← Certificado compartido de clientes mTLS y DDS (client.pem, client.key)
│       └── README.md
├── cyclonedds/                  ← Políticas XML firmadas (governance.p7s, permissions.p7s)
│   └── README.md
└── zeromq/                      ← Claves CurveZMQ (Z85) + lista blanca ZAP
    ├── README.md
    └── authorized_clients/      ← Solo claves públicas (.key) de clientes permitidos
        └── README.md
```

---

## Orden recomendado para generarlo todo

Sigue los tutoriales en este orden exacto (el paso 4 depende del paso 1 y 3):

1. **[1. Crear la CA raíz (`pki/ca/README.md`)](./pki/ca/README.md)** → genera `ca.pem` y `ca.key`.
2. **[2. Crear el certificado de servidor (`pki/server/README.md`)](./pki/server/README.md)** → genera `server.pem` y `server.key` (válido para `localhost`, `127.0.0.1` y nombres Docker).
3. **[3. Crear el certificado de cliente (`pki/client/README.md`)](./pki/client/README.md)** → genera `client.pem` y `client.key` (válido para mTLS, RabbitMQ `EXTERNAL` y Cyclone DDS).
4. **[4. Firmar políticas de Cyclone DDS (`cyclonedds/README.md`)](./cyclonedds/README.md)** → genera `governance.p7s` y `permissions.p7s` usando la CA del paso 1.
5. **[5. Generar claves de ZeroMQ (`zeromq/README.md`)](./zeromq/README.md)** → genera las claves Curve25519/Z85 y rellena [`zeromq/authorized_clients/`](./zeromq/authorized_clients/README.md).

---

## Qué archivo usa cada tecnología

Con una sola PKI (`ca.pem`, `server.pem/key`, `client.pem/key`) cubres **5 de las 6 tecnologías**:

| Tecnología | `caPath` | Servidor / Broker | Cliente (`certPath` / `keyPath`) | Extra específico |
|---|---|---|---|---|
| **gRPC** | `security/pki/ca/ca.pem` | `server.pem` + `server.key` | `client.pem` + `client.key` (mTLS opcional) | `authToken` opcional (requiere `useEncryption=true`) |
| **FastAPI** | `security/pki/ca/ca.pem` | `server.pem` + `server.key` | `client.pem` + `client.key` (mTLS opcional) | `authToken` opcional (requiere `useEncryption=true`) |
| **Redpanda** | `security/pki/ca/ca.pem` | Montar `ca.pem`, `server.pem`, `server.key` en Docker | `client.pem` + `client.key` (mTLS) | `saslUsername` / `saslPassword` opcional (`SCRAM-SHA-256`) |
| **RabbitMQ** | `security/pki/ca/ca.pem` | Montar `ca.pem`, `server.pem`, `server.key` en Docker | `client.pem` + `client.key` (mTLS / `EXTERNAL`) | Usuario propio (no `guest`) o `rabbitMQSaslMechanism=EXTERNAL` (usa el `CN=tfg-client`) |
| **Cyclone DDS** | `security/pki/ca/ca.pem` | *(sin broker, P2P)* | `client.pem` + `client.key` | `governancePath=security/cyclonedds/governance.p7s` y `permissionsPath=security/cyclonedds/permissions.p7s` |
| **ZeroMQ** | *(no usa X.509)* | `curveServerSecretKey` (de `zeromq/server.key_secret`) + `curveClientKeysDir=security/zeromq/authorized_clients` | `curveServerPublicKey`, `curveClientPublicKey`, `curveClientSecretKey` | Copiar `client.key` dentro de `security/zeromq/authorized_clients/` |

---

## Comprobación rápida de requisitos

Antes de empezar, asegúrate de tener instalados:
- **OpenSSL** (para `pki/` y `cyclonedds/`): en Windows viene incluido con **Git Bash** (`openssl version`).
- **Python con `pyzmq`** (para `zeromq/`): ya está en el entorno virtual del proyecto (`src/python/venv/Scripts/python.exe`).
