# PKI Compartida (`security/pki/`)

Esta carpeta contiene la **Infraestructura de Clave Pública (PKI)** común para las 5 tecnologías basadas en certificados X.509: **gRPC, FastAPI, Redpanda, RabbitMQ y Cyclone DDS**.

---

## Cómo encajan las 3 subcarpetas

```text
           [ ca/ ]  ca.pem + ca.key  (Tu "Notaría" raíz)
              │
      ┌───────┴───────┐
      ▼               ▼
  [ server/ ]     [ client/ ]
  server.pem      client.pem
  server.key      client.key
```

1. **`ca/`**: Es tu propia Autoridad Certificadora. Todos los clientes y servidores confían en `ca.pem`.
2. **`server/`**: El certificado que muestran los servidores y brokers (gRPC, FastAPI, Redpanda, RabbitMQ). Incluye múltiples **SAN** (`localhost`, `127.0.0.1`, `redpanda`, `rabbitmq`, `grpc`, `fastapi`, `host.docker.internal`) para servir en todos ellos sin errores de verificación de nombre de host.
3. **`client/`**: El certificado que muestran los clientes en mTLS y los participantes en Cyclone DDS. Tiene `CN=tfg-client` (para que RabbitMQ `EXTERNAL` pueda identificar al usuario) y `extendedKeyUsage = clientAuth, serverAuth` (para que también sirva en el handshake mutuo de Cyclone DDS).

---

## Nota importante sobre Windows

Si estás en Windows, abre **Git Bash** (incluido con Git for Windows) para ejecutar los comandos `openssl`:

- Comprueba que funciona con:
  ```bash
  openssl version
  ```
- **Truco para Git Bash en Windows:** Git Bash convierte automáticamente los argumentos que empiezan por `/` (como `-subj "/CN=..."`) en rutas de Windows (`C:/Program Files/Git/CN=...`), lo cual rompe OpenSSL.
  - Para evitarlo, en estos tutoriales **usamos archivos de configuración o `MSYS_NO_PATHCONV=1`** antes del comando `openssl`. Si usas Linux, macOS o WSL, `MSYS_NO_PATHCONV=1` simplemente se ignora sin problema.

---

## Tutoriales paso a paso

Ejecútalos en este orden:

1. [Paso 1: Generar la CA raíz (`ca/README.md`)](./ca/README.md)
2. [Paso 2: Generar el certificado de servidor (`server/README.md`)](./server/README.md)
3. [Paso 3: Generar el certificado de cliente (`client/README.md`)](./client/README.md)

---

## Verificación final de toda la PKI

Cuando hayas completado los 3 pasos, ejecuta esto desde `security/pki/` para confirmar que la cadena de confianza es válida:

```bash
openssl verify -CAfile ca/ca.pem server/server.pem
openssl verify -CAfile ca/ca.pem client/client.pem
```

Ambos comandos deben responder:
```text
server/server.pem: OK
client/client.pem: OK
```
