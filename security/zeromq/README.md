# Paso 5: Claves CurveZMQ y ZAP para ZeroMQ (`security/zeromq/`)

A diferencia de las otras 5 tecnologías, **ZeroMQ no usa TLS ni certificados X.509**. En su lugar utiliza **CurveZMQ** (basado en Curve25519) con claves de **40 caracteres en formato Z85** y un autenticador **ZAP** que comprueba una carpeta de claves públicas autorizadas (`authorized_clients/`).

El formato de archivo `.key` / `.key_secret` que genera `pyzmq` es el estándar ZPL de ZeroMQ y funciona **de forma idéntica en Java (JeroMQ `ZAuth`) y en Python (PyZMQ `ThreadAuthenticator`)**.

---

## 1. Genera las claves del Broker (servidor) y del Cliente

Desde la **raíz del repositorio**, ejecuta este comando con el Python del entorno virtual del proyecto (`pyzmq` ya está instalado ahí):

### En Windows (PowerShell):
```powershell
.\src\python\venv\Scripts\python.exe -c "import zmq.auth; zmq.auth.create_certificates('security/zeromq', 'server'); zmq.auth.create_certificates('security/zeromq', 'client'); print('Claves CurveZMQ generadas correctamente')"
```

### En Linux / macOS / Git Bash:
```bash
python -c "import zmq.auth; zmq.auth.create_certificates('security/zeromq', 'server'); zmq.auth.create_certificates('security/zeromq', 'client'); print('Claves CurveZMQ generadas correctamente')"
```

Esto creará 4 archivos dentro de `security/zeromq/`:
- `server.key` → Clave **pública** del broker.
- `server.key_secret` → Clave pública + **secreta** del broker (¡NO compartir!).
- `client.key` → Clave **pública** del cliente.
- `client.key_secret` → Clave pública + **secreta** del cliente (¡NO compartir!).

---

## 2. Autoriza al cliente en ZAP (`authorized_clients/`)

Copia **únicamente la clave pública** del cliente (`client.key`, nunca `.key_secret`) a la subcarpeta `authorized_clients/`:

### En Windows (PowerShell):
```powershell
Copy-Item security\zeromq\client.key security\zeromq\authorized_clients\client.key
```

### En Linux / macOS / Git Bash:
```bash
cp security/zeromq/client.key security/zeromq/authorized_clients/client.key
```

Consulta [`authorized_clients/README.md`](./authorized_clients/README.md) para más detalles sobre cómo añadir o revocar clientes.

---

## 3. Cómo leer las claves Z85 (40 caracteres) para tu configuración

Tu `ZmqBroker` y tus clientes (`ZmqSender` / `ZmqReceiver`) reciben las claves como strings de 40 caracteres en `EndpointConfig.extraParams`. Puedes verlos fácilmente ejecutando:

### En Windows (PowerShell):
```powershell
.\src\python\venv\Scripts\python.exe -c "import zmq.auth; sp, ss = zmq.auth.load_certificate('security/zeromq/server.key_secret'); cp, cs = zmq.auth.load_certificate('security/zeromq/client.key_secret'); print('curveServerPublicKey =', sp.decode()); print('curveServerSecretKey =', ss.decode()); print('curveClientPublicKey =', cp.decode()); print('curveClientSecretKey =', cs.decode())"
```

### En Linux / macOS / Git Bash:
```bash
python -c "import zmq.auth; sp, ss = zmq.auth.load_certificate('security/zeromq/server.key_secret'); cp, cs = zmq.auth.load_certificate('security/zeromq/client.key_secret'); print('curveServerPublicKey =', sp.decode()); print('curveServerSecretKey =', ss.decode()); print('curveClientPublicKey =', cp.decode()); print('curveClientSecretKey =', cs.decode())"
```

---

## 4. Cómo pasarlas a tu código (Java y Python)

Con `useEncryption = true`:

- **En el Broker (`ZmqBroker`):**
  - `extraParams["curveServerSecretKey"]`: valor de `curveServerSecretKey` (40 caracteres)
  - `extraParams["curveClientKeysDir"]`: `security/zeromq/authorized_clients`

- **En los Clientes (`ZmqSender` / `ZmqReceiver`):**
  - `extraParams["curveServerPublicKey"]`: valor de `curveServerPublicKey` (40 caracteres)
  - `extraParams["curveClientPublicKey"]`: valor de `curveClientPublicKey` (40 caracteres)
  - `extraParams["curveClientSecretKey"]`: valor de `curveClientSecretKey` (40 caracteres)
