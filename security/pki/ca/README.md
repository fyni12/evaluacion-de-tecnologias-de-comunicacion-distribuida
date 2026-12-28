# Paso 1: Crear la Autoridad Certificadora Raíz (`security/pki/ca/`)

La **CA (Certificate Authority)** es la "notaría" que firma tanto el certificado del servidor como el del cliente (y también las políticas de Cyclone DDS).

Al final de este tutorial tendrás dos archivos aquí:
- `ca.key` → Clave privada de la CA (**secreta**, solo se usa para firmar certificados y políticas).
- `ca.pem` → Certificado público de la CA (**se comparte** con todos los servidores y clientes en `caPath`).

---

## 1. Sitúate en esta carpeta

Abre **Git Bash** (Windows) o una terminal (Linux/macOS/WSL) y entra en `security/pki/ca/`:

```bash
cd security/pki/ca
```

---

## 2. Genera la clave privada de la CA (`ca.key`)

Usamos `genpkey` con RSA 4096 bits (genera formato moderno PKCS#8):

```bash
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:4096 -out ca.key
```

---

## 3. Genera el certificado raíz autofirmado (`ca.pem`)

Este certificado será válido durante 10 años (3650 días) y llevará las extensiones `CA:TRUE` y `digitalSignature,keyCertSign,cRLSign` (incluimos `digitalSignature` para que la CA también pueda firmar en formato S/MIME las políticas `.p7s` de Cyclone DDS):

```bash
MSYS_NO_PATHCONV=1 openssl req -x509 -new -key ca.key -sha256 -days 3650 \
  -subj "/C=ES/ST=Leon/L=Leon/O=UniLeon/OU=TFG/CN=TFG-Root-CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,digitalSignature,keyCertSign,cRLSign" \
  -out ca.pem
```

> **¿Qué es `MSYS_NO_PATHCONV=1`?** Evita que Git Bash en Windows corrompa `/C=ES/...` convirtiéndolo en una ruta de disco. En Linux/macOS no afecta a nada.

---

## 4. Verifica que se ha creado correctamente

```bash
openssl x509 -in ca.pem -noout -subject -issuer -dates
```

Deberías ver algo parecido a:
```text
subject=C = ES, ST = Leon, L = Leon, O = UniLeon, OU = TFG, CN = TFG-Root-CA
issuer=C = ES, ST = Leon, L = Leon, O = UniLeon, OU = TFG, CN = TFG-Root-CA
notBefore=...
notAfter=...
```

---

## Siguiente paso

Continúa con **[Paso 2: Certificado de servidor (`../server/README.md`)](../server/README.md)**.
