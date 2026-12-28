# Clientes Autorizados por ZAP (`security/zeromq/authorized_clients/`)

Esta carpeta actúa como la **lista blanca (whitelist)** del broker ZeroMQ (`ZmqBroker`) cuando `useEncryption = true`.

En tu configuración del broker, apunta a esta carpeta con:
- `extraParams["curveClientKeysDir"] = "security/zeromq/authorized_clients"`

---

## Qué archivos van aquí

- **SÍ:** Archivos de clave **pública** (`.key`) de cada cliente al que quieres permitir conectarse (por ejemplo, `client.key`, `java-sender.key`, `python-receiver.key`).
- **NO:** **Nunca** copies aquí archivos `.key_secret` (las claves privadas deben quedarse fuera de esta carpeta).

---

## Cómo añadir un nuevo cliente

1. Genera su par de claves en `security/zeromq/` (ver [`../README.md`](../README.md)):
   ```powershell
   .\src\python\venv\Scripts\python.exe -c "import zmq.auth; zmq.auth.create_certificates('security/zeromq', 'nuevo_cliente')"
   ```
2. Copia solo su clave pública `.key` a esta carpeta:
   ```powershell
   Copy-Item security\zeromq\nuevo_cliente.key security\zeromq\authorized_clients\nuevo_cliente.key
   ```

---

## Cómo revocar un cliente

Simplemente **borra su archivo `.key`** de esta carpeta. A partir de ese momento, ZAP rechazará sus conexiones aunque tenga la clave pública del servidor.
