# Paso 3: Crear el Certificado Compartido de Cliente (`security/pki/client/`)

Este único certificado lo usan **todos los clientes (mTLS) y participantes P2P** del proyecto:
- **gRPC** (`GRPCClient`, `GRPCReceiver` con mTLS)
- **FastAPI** (`FastApiSender`, `FastApiReceiver` con mTLS)
- **Redpanda** (`KafkaProducerImpl`, `KafkaConsumerImpl` con mTLS)
- **RabbitMQ** (`RabbitMQPublisher`, `RabbitMQReceiver` con mTLS y `SASL EXTERNAL`)
- **Cyclone DDS** (`CycloneDDSPublisher`, `CycloneDDSSubscriber` como identidad X.509)

Al final de este tutorial tendrás aquí:
- `client.key` → Clave privada del cliente en formato PKCS#8 (`-----BEGIN PRIVATE KEY-----`).
- `client.pem` → Certificado público del cliente firmado por tu CA, con `CN=tfg-client`.

---

## Prerrequisito

Haber completado el [Paso 1 (`../ca/README.md`)](../ca/README.md) para que existan `../ca/ca.pem` y `../ca/ca.key`.

---

## 1. Sitúate en esta carpeta

```bash
cd security/pki/client
```

---

## 2. Genera la clave privada del cliente (`client.key`)

```bash
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out client.key
```

---

## 3. Crea la solicitud de firma (`client.csr`)

> **Importante sobre `CN=tfg-client`:**
> - En **RabbitMQ** con `SASL EXTERNAL` (`RMQ_ENABLE_EXTERNAL_AUTH=true`), el broker lee el `CN` del certificado para autenticar al usuario. Si usas `CN=tfg-client`, solo tienes que asegurarte de crear el usuario `tfg-client` en RabbitMQ (sin necesidad de contraseña).
> - En **Cyclone DDS**, el Subject DN completo de este certificado debe coincidir exactamente con `<subject_name>` en `security/cyclonedds/permissions.xml`.

```bash
MSYS_NO_PATHCONV=1 openssl req -new -key client.key \
  -subj "/C=ES/ST=Leon/L=Leon/O=UniLeon/OU=TFG/CN=tfg-client" \
  -out client.csr
```

---

## 4. Crea el archivo de extensiones (`client.ext`)

Incluimos tanto `clientAuth` (para mTLS en gRPC, FastAPI, Redpanda y RabbitMQ) como `serverAuth` (para que Cyclone DDS pueda realizar autenticación mutua entre participantes sin rechazar el propósito del certificado):

```bash
cat > client.ext << 'EOF'
authorityKeyIdentifier=keyid,issuer
basicConstraints=CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = clientAuth, serverAuth
EOF
```

---

## 5. Firma el certificado con tu CA (`client.pem`)

```bash
openssl x509 -req -in client.csr \
  -CA ../ca/ca.pem -CAkey ../ca/ca.key -CAcreateserial \
  -out client.pem -days 825 -sha256 \
  -extfile client.ext
```

---

## 6. Verifica el resultado y apunta el Subject DN

Comprueba la cadena de confianza:

```bash
openssl verify -CAfile ../ca/ca.pem client.pem
```

Muestra el **Subject DN exacto en formato RFC 2253** (lo necesitarás en el siguiente paso para `permissions.xml` de Cyclone DDS):

```bash
openssl x509 -in client.pem -noout -subject -nameopt RFC2253
```

Verás una línea como:
```text
subject=CN=tfg-client,OU=TFG,O=UniLeon,L=Leon,ST=Leon,C=ES
```

Guarda ese valor (`CN=tfg-client,OU=TFG,O=UniLeon,L=Leon,ST=Leon,C=ES`) para el paso de Cyclone DDS.

---

## Siguiente paso

- Si vas a usar **Cyclone DDS**, continúa con **[Paso 4: Políticas de Cyclone DDS (`../../cyclonedds/README.md`)](../../cyclonedds/README.md)**.
- Si vas a usar **ZeroMQ**, continúa con **[Paso 5: Claves CurveZMQ (`../../zeromq/README.md`)](../../zeromq/README.md)**.
