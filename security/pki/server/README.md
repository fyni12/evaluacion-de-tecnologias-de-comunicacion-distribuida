# Paso 2: Crear el Certificado Compartido de Servidor (`security/pki/server/`)

Este único certificado lo usan **todos los servidores y brokers TLS** del proyecto:
- **gRPC** (`GRPCServer`)
- **FastAPI** (`FastApiServer`)
- **Redpanda** (contenedor Docker)
- **RabbitMQ** (contenedor Docker)

Al final de este tutorial tendrás aquí:
- `server.key` → Clave privada del servidor en formato PKCS#8 (`-----BEGIN PRIVATE KEY-----`, obligatorio para Java Netty/gRPC).
- `server.pem` → Certificado público del servidor firmado por tu CA, con todos los **SAN** necesarios para `localhost`, `127.0.0.1` y nombres de contenedores Docker.

---

## Prerrequisito

Haber completado el [Paso 1 (`../ca/README.md`)](../ca/README.md) para que existan `../ca/ca.pem` y `../ca/ca.key`.

---

## 1. Sitúate en esta carpeta

```bash
cd security/pki/server
```

---

## 2. Genera la clave privada del servidor (`server.key`)

```bash
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out server.key
```

> **Por qué `genpkey`:** Genera siempre formato PKCS#8 (`BEGIN PRIVATE KEY`), que es compatible tanto con Python como con Java (Netty/gRPC, Kafka, RabbitMQ, OkHttp).

---

## 3. Crea la solicitud de firma (`server.csr`)

```bash
MSYS_NO_PATHCONV=1 openssl req -new -key server.key \
  -subj "/C=ES/ST=Leon/L=Leon/O=UniLeon/OU=TFG/CN=localhost" \
  -out server.csr
```

---

## 4. Crea el archivo de extensiones SAN (`server.ext`)

Los navegadores, Java y Python **ignoran el `CN` y exigen `subjectAltName` (SAN)** para validar el hostname. Creamos `server.ext` con todos los nombres desde los que te conectarás (local y Docker):

```bash
cat > server.ext << 'EOF'
authorityKeyIdentifier=keyid,issuer
basicConstraints=CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = @alt_names

[alt_names]
DNS.1 = localhost
DNS.2 = redpanda
DNS.3 = rabbitmq
DNS.4 = grpc
DNS.5 = fastapi
DNS.6 = host.docker.internal
IP.1 = 127.0.0.1
IP.2 = ::1
EOF
```

> **Si usas otra IP o hostname** (por ejemplo, dos ordenadores en red local `192.168.1.50`), añade `IP.3 = 192.168.1.50` o `DNS.7 = mi-servidor.local` en `server.ext` y vuelve a ejecutar el paso 5.

---

## 5. Firma el certificado con tu CA (`server.pem`)

```bash
openssl x509 -req -in server.csr \
  -CA ../ca/ca.pem -CAkey ../ca/ca.key -CAcreateserial \
  -out server.pem -days 825 -sha256 \
  -extfile server.ext
```

---

## 6. Verifica el resultado

Comprueba la cadena de confianza y que los SAN se hayan incluido:

```bash
openssl verify -CAfile ../ca/ca.pem server.pem
openssl x509 -in server.pem -noout -text | grep -A 2 "Subject Alternative Name"
```

También verifica que `server.key` empieza por `-----BEGIN PRIVATE KEY-----` (PKCS#8):

```bash
head -n 1 server.key
```

---

## Nota sobre Docker (Redpanda y RabbitMQ)

Cuando montes `security/pki/` como volumen en Docker (por ejemplo `-v ./security/pki:/certs:ro`), los usuarios internos de Redpanda (`redpanda`) y RabbitMQ (`rabbitmq`) necesitan permiso de lectura sobre `server.key`. Si ejecutas Docker en Linux/WSL y ves `Permission denied` leyendo `server.key`, ejecuta:

```bash
chmod 644 server.key
```

*(En Windows con Docker Desktop los archivos montados ya son legibles por el contenedor.)*

---

## Siguiente paso

Continúa con **[Paso 3: Certificado de cliente (`../client/README.md`)](../client/README.md)**.
