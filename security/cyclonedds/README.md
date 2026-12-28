# Paso 4: Políticas Firmadas de Cyclone DDS (`security/cyclonedds/`)

**Cyclone DDS** reutiliza los certificados X.509 de `security/pki/` (`ca.pem`, `client.pem`, `client.key`), pero el estándar **OMG DDS Security** exige además dos documentos XML firmados criptográficamente (en formato **S/MIME `.p7s`**):

1. **`governance.p7s`**: Define las reglas globales del dominio DDS (qué se cifra y si se bloquean participantes sin autenticar).
2. **`permissions.p7s`**: Define qué puede publicar o suscribir cada participante (identificado por el `subject_name` de su certificado `client.pem`).

> **Por qué deben estar firmados:** Si alguien modifica el XML a mano para darse más permisos, la firma `.p7s` deja de coincidir con `ca.pem` y Cyclone DDS rechaza arrancar.

---

## Prerrequisitos

Haber completado:
- [Paso 1: CA raíz (`../pki/ca/README.md`)](../pki/ca/README.md) → `../pki/ca/ca.pem` y `../pki/ca/ca.key`
- [Paso 3: Certificado de cliente (`../pki/client/README.md`)](../pki/client/README.md) → `../pki/client/client.pem`

---

## 1. Sitúate en esta carpeta

```bash
cd security/cyclonedds
```

---

## 2. Crea `governance.xml`

Este archivo activa cifrado completo (`ENCRYPT`) para descubrimiento, liveliness, RTPS, metadatos y payload en el dominio `0`, y bloquea participantes no autenticados:

```bash
cat > governance.xml << 'EOF'
<?xml version="1.0" encoding="utf-8"?>
<dds xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
     xsi:noNamespaceSchemaLocation="http://www.omg.org/spec/DDS-SECURITY/20170901/omg_shared_ca_governance.xsd">
  <domain_access_rules>
    <domain_rule>
      <domains>
        <id>0</id>
      </domains>
      <allow_unauthenticated_participants>false</allow_unauthenticated_participants>
      <enable_join_access_control>true</enable_join_access_control>
      <discovery_protection_kind>ENCRYPT</discovery_protection_kind>
      <liveliness_protection_kind>ENCRYPT</liveliness_protection_kind>
      <rtps_protection_kind>ENCRYPT</rtps_protection_kind>
      <topic_access_rules>
        <topic_rule>
          <topic_expression>*</topic_expression>
          <enable_discovery_protection>true</enable_discovery_protection>
          <enable_liveliness_protection>true</enable_liveliness_protection>
          <enable_read_access_control>true</enable_read_access_control>
          <enable_write_access_control>true</enable_write_access_control>
          <metadata_protection_kind>ENCRYPT</metadata_protection_kind>
          <data_protection_kind>ENCRYPT</data_protection_kind>
        </topic_rule>
      </topic_access_rules>
    </domain_rule>
  </domain_access_rules>
</dds>
EOF
```

---

## 3. Crea `permissions.xml`

Asegúrate de que `<subject_name>` coincide **exactamente** con la salida de:
```bash
openssl x509 -in ../pki/client/client.pem -noout -subject -nameopt RFC2253
```

Si seguiste el Paso 3 al pie de la letra, el valor es `CN=tfg-client,OU=TFG,O=UniLeon,L=Leon,ST=Leon,C=ES`:

```bash
cat > permissions.xml << 'EOF'
<?xml version="1.0" encoding="utf-8"?>
<dds xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
     xsi:noNamespaceSchemaLocation="http://www.omg.org/spec/DDS-SECURITY/20170901/omg_shared_ca_permissions.xsd">
  <permissions>
    <grant name="tfg_client_grant">
      <subject_name>CN=tfg-client,OU=TFG,O=UniLeon,L=Leon,ST=Leon,C=ES</subject_name>
      <validity>
        <not_before>2025-01-01T00:00:00</not_before>
        <not_after>2035-01-01T00:00:00</not_after>
      </validity>
      <allow_rule>
        <domains>
          <id>0</id>
        </domains>
        <publish>
          <topics>
            <topic>*</topic>
          </topics>
        </publish>
        <subscribe>
          <topics>
            <topic>*</topic>
          </topics>
        </subscribe>
      </allow_rule>
      <default>DENY</default>
    </grant>
  </permissions>
</dds>
EOF
```

---

## 4. Firma ambos documentos en formato S/MIME (`.p7s`)

Usamos la misma CA (`../pki/ca/ca.pem` y `../pki/ca/ca.key`) para firmar `governance.xml` y `permissions.xml`:

```bash
openssl smime -sign -in governance.xml -text -out governance.p7s \
  -signer ../pki/ca/ca.pem -inkey ../pki/ca/ca.key

openssl smime -sign -in permissions.xml -text -out permissions.p7s \
  -signer ../pki/ca/ca.pem -inkey ../pki/ca/ca.key
```

---

## 5. Verifica las firmas

```bash
openssl smime -verify -in governance.p7s -CAfile ../pki/ca/ca.pem -out /dev/null
openssl smime -verify -in permissions.p7s -CAfile ../pki/ca/ca.pem -out /dev/null
```

Ambos comandos deben responder:
```text
Verification successful
```

> **Si ves `Verify error: unsuitable certificate purpose`:** significa que `ca.pem` se generó sin `digitalSignature` en `keyUsage`. Regenera solo `ca.pem` (reutilizando la misma `ca.key`) siguiendo el paso 3 de [`../pki/ca/README.md`](../pki/ca/README.md) y vuelve a ejecutar los pasos 4 y 5 de este tutorial.

---

## Cómo pasarlos a tu código (Java y Python)

En tu `EndpointConfig` con `useEncryption = true`:
- `caPath`: `security/pki/ca/ca.pem`
- `certPath`: `security/pki/client/client.pem`
- `keyPath`: `security/pki/client/client.key`
- `extraParams["governancePath"]`: `security/cyclonedds/governance.p7s`
- `extraParams["permissionsPath"]`: `security/cyclonedds/permissions.p7s`
- *(Opcional)* `extraParams["permissionsCaPath"]`: por defecto reutiliza `caPath` (`security/pki/ca/ca.pem`).
