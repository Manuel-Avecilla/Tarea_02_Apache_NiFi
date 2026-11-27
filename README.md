# Tarea 02 · Apache NiFi — Pipeline de telemetría HIDROSUR

Flujo de ingesta de ficheros JSON de telemetría con **Apache NiFi**, validación contra esquema y distribución a **PostgreSQL**, **MinIO (S3)** y **Neo4j**.

> [!IMPORTANT]
> La guía es secuencial: sigue los pasos **en orden** y no te saltes ninguno (servicios, relaciones y *terminate* incluidos), o el flujo no funcionará.

---

## Índice

1. [Preparar el entorno](#1--preparar-el-entorno)
2. [Crear el flujo manualmente (paso a paso)](#2--crear-el-flujo-manualmente-paso-a-paso)
   - [2.0 Crear el Process Group](#20-crear-el-process-group)
   - [2.1 Esquema del flujo](#21-esquema-del-flujo)
   - [2.2 GetFile](#22-getfile)
   - [2.3 ValidateJson](#23-validatejson)
   - [2.4 PutFile (errores)](#24-putfile-errores)
   - [2.5 Bloque PostgreSQL](#25-bloque-postgresql)
   - [2.6 Bloque MinIO (S3)](#26-bloque-minio-s3)
   - [2.7 Bloque Neo4j](#27-bloque-neo4j)
3. [Crear el flujo importando el JSON](#3--crear-el-flujo-importando-el-json)
4. [Ejecutar el generador de telemetría (Python)](#4--ejecutar-el-generador-de-telemetría-python)
5. [Comprobaciones](#5--comprobaciones)
6. [Acceso a servicios (credenciales)](#6--acceso-a-servicios-credenciales)
7. [Parar el Docker y limpiar volúmenes](#7--parar-el-docker-y-limpiar-volúmenes)

---

## 1 · Preparar el entorno

Levanta los contenedores:

```bash
docker compose up -d
```

---

## 2 · Crear el flujo manualmente (paso a paso)

> [!TIP]
> Si prefieres no montarlo a mano, salta a [3 · Crear el flujo importando el JSON](#3--crear-el-flujo-importando-el-json).

### Recetas que se repiten en toda la guía

**Añadir un procesador**
1. Arrastra un procesador al canvas.
2. Selecciona el tipo indicado en cada paso.
3. Doble clic sobre el procesador para abrir su configuración.
4. Rellena las propiedades indicadas.

**Crear una relación (flecha) entre procesadores**
1. Pasa el ratón sobre el procesador origen: aparece una **flecha en el centro**.
2. Mantenla pulsada y arrástrala hasta el procesador destino.
3. Marca en el diálogo las relaciones indicadas.

**Crear un Controller Service desde un procesador**
1. En la propiedad correspondiente, pulsa los **tres puntos** → *Create new service* (o *Go to service*).
2. Entra en su configuración y rellena las propiedades.
3. **Verifica** y **activa** (*Enable*) el servicio.
4. Vuelve al procesador.

**Relationships → terminate**: en la pestaña *Relationships* del procesador, marca *Terminate* en las relaciones indicadas.

---

### 2.0 Crear el Process Group

En el canvas principal de NiFi:

1. Arrastra un **Process Group** al canvas.
2. Ponle el nombre:
   ```text
   PG_HIDROSUR
   ```
3. Entra dentro haciendo **doble clic**.

### 2.1 Esquema del flujo

Dentro del Process Group hay que crear esta estructura:

```mermaid
flowchart LR
    A[GetFile] -->|success| B{ValidateJson}
    
    B -->|failure, invalid| F[PutFile]
    B -->|valid| C[PutDatabaseRecord]
    B -->|valid| D[PutS3Object]
    B -->|valid| E[EvaluateJsonPath]
    
    C -->|failure, retry| F
    E -->|matched| G[RouteOnAttribute]
    G -->|alerta| H[ExecuteGraphQuery]

    style A fill:#2b3137,stroke:#58a6ff,color:#fff
    style B fill:#2b3137,stroke:#d29922,color:#fff
    style C fill:#2b3137,stroke:#3fb950,color:#fff
    style D fill:#2b3137,stroke:#3fb950,color:#fff
    style E fill:#2b3137,stroke:#a371f7,color:#fff
    style F fill:#2b3137,stroke:#f85149,color:#fff
    style G fill:#2b3137,stroke:#a371f7,color:#fff
    style H fill:#2b3137,stroke:#f85149,color:#fff
```

**Resumen de relaciones a crear**

| # | Origen | Destino | Relaciones a marcar |
| :-: | --- | --- | --- |
| 1 | `GetFile` | `ValidateJson` | `success` |
| 2 | `ValidateJson` | `PutFile` | `failure`, `invalid` |
| 3 | `ValidateJson` | `PutDatabaseRecord` | `valid` |
| 4 | `ValidateJson` | `PutS3Object` | `valid` |
| 5 | `ValidateJson` | `EvaluateJsonPath` | `valid` |
| 6 | `PutDatabaseRecord` | `PutFile` | `failure`, `retry` |
| 7 | `EvaluateJsonPath` | `RouteOnAttribute` | `matched` |
| 8 | `RouteOnAttribute` | `ExecuteGraphQuery` | `alerta` |

> [!NOTE]
> Las relaciones 3, 4 y 5 (`valid`) aparecen en el esquema pero no estaban descritas en el texto original; se han añadido aquí para que el flujo quede completo. Cada relación se explica en su paso correspondiente.

---

### 2.2 GetFile

**Tipo de procesador:** `GetFile`

| Property | Value |
| --- | --- |
| Input Directory | `/opt/nifi/entrada_json` |
| File Filter | `.*\.json` |
| Keep Source File | `false` |
| Minimum File Age | `0 sec` |
| Maximum File Age | *(vacío)* |
| Polling Interval | `1 sec` |

---

### 2.3 ValidateJson

**Tipo de procesador:** `ValidateJson`

| Property | Value |
| --- | --- |
| Schema Access Strategy | `JSON Schema Property` |
| JSON Schema | *(pega el esquema del bloque inferior)* |
| JSON Schema Version | `Draft 2020-12` |
| Max String Length | `20 MB` |

**Valor de `JSON Schema`:**

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "required": [
    "id_evento",
    "estacion_id",
    "estacion_nombre",
    "provincia",
    "temperatura_c",
    "caudal_m3s",
    "estado",
    "timestamp"
  ],
  "properties": {
    "id_evento": {
      "type": "integer"
    },
    "estacion_id": {
      "type": "string"
    },
    "estacion_nombre": {
      "type": "string"
    },
    "provincia": {
      "type": "string"
    },
    "temperatura_c": {
      "type": "number"
    },
    "caudal_m3s": {
      "type": "number"
    },
    "estado": {
      "type": "string",
      "enum": ["NORMAL", "ALERTA"]
    },
    "timestamp": {
      "type": "string",
      "format": "date-time"
    }
  }
}
```

**Relación a crear**

- `GetFile` → `ValidateJson` · relación: **`success`**

---

### 2.4 PutFile (errores)

**Tipo de procesador:** `PutFile`

| Property | Value |
| --- | --- |
| Directory | `/opt/nifi/errores` |
| Conflict Resolution Strategy | `replace` |
| Create Missing Directories | `true` |

**Relationships → terminate**

- [x] `failure`
- [x] `success`

**Relación a crear**

- `ValidateJson` → `PutFile` · relaciones: **`failure`** e **`invalid`**

> Después de esto se construyen los bloques de **PostgreSQL**, **MinIO (S3)** y **Neo4j**.

---

### 2.5 Bloque PostgreSQL

**Tipo de procesador:** `PutDatabaseRecord`

| Property | Value |
| --- | --- |
| Record Reader | `JsonTreeReader` |
| Database Type | `PostgreSQL` |
| Statement Type | `INSERT` |
| Database Connection Pooling Service | `DBCPConnectionPool` |
| Database Name | `hidrosur` |
| Schema Name | `public` |
| Table Name | `telemetria` |

**Relationships → terminate**

- [x] `success`

> [!NOTE]
> `JsonTreeReader` y `DBCPConnectionPool` son **servicios que hay que crear**. Desde la propia tabla de propiedades, en los **tres puntos** de cada una, se puede crear el servicio (ver [receta](#recetas-que-se-repiten-en-toda-la-guía)).

#### Servicio 1 · `JsonTreeReader`

Tres puntos → *Go to service*. Configuración:

| Property | Value |
| --- | --- |
| Schema Access Strategy | `Use 'Schema Text' Property` |
| Schema Text | *(pega el esquema Avro del bloque inferior)* |
| Starting Field Strategy | `Root Node` |
| Max String Length | `20 MB` |
| Allow Comments | `false` |
| Date Format | *No value set* |
| Time Format | *No value set* |
| Timestamp Format | `yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX` |

**Valor de `Schema Text` (esquema Avro):**

```json
{
  "type": "record",
  "name": "Telemetria",
  "fields": [
    {
      "name": "id_evento",
      "type": "int"
    },
    {
      "name": "estacion_id",
      "type": "string"
    },
    {
      "name": "estacion_nombre",
      "type": ["null", "string"],
      "default": null
    },
    {
      "name": "provincia",
      "type": ["null", "string"],
      "default": null
    },
    {
      "name": "temperatura_c",
      "type": ["null", "double"],
      "default": null
    },
    {
      "name": "caudal_m3s",
      "type": ["null", "double"],
      "default": null
    },
    {
      "name": "estado",
      "type": "string"
    },
    {
      "name": "timestamp",
      "type": {
        "type": "long",
        "logicalType": "timestamp-micros"
      }
    }
  ]
}
```

**Verifica y activa** el servicio, después vuelve al procesador.

#### Servicio 2 · `DBCPConnectionPool`

Se crea de la misma forma. Propiedades:

| Property | Value |
| --- | --- |
| Database Connection URL | `jdbc:postgresql://postgres:5432/hidrosur` |
| Database Driver Class Name | `org.postgresql.Driver` |
| Database Driver Location(s) | `/opt/nifi/drivers/postgresql-42.7.8.jar` |
| Database User | `admin` |
| Password | `postgres123` |
| Validation query | `SELECT 1` |

**Verifica y activa** el servicio, después vuelve al procesador.

#### Relación a crear

Una vez terminada la configuración de `PutDatabaseRecord`:

- `ValidateJson` → `PutDatabaseRecord` · relación: **`valid`**
- `PutDatabaseRecord` → `PutFile` (el creado en 2.4) · relaciones: **`failure`** y **`retry`**

Con esto queda terminado el apartado de **PostgreSQL**.

---

### 2.6 Bloque MinIO (S3)

**Tipo de procesador:** `PutS3Object`

| Property | Value |
| --- | --- |
| Bucket | `hidrosur-telemetria` |
| AWS Credentials Provider service | `AWSCredentialsProviderControllerService` |
| Endpoint Override URL | `http://minio:9000` |

**Relationships → terminate**

- [x] `failure`
- [x] `success`

> [!NOTE]
> `AWSCredentialsProviderControllerService` es un **servicio que hay que crear**.

#### Servicio · `AWSCredentialsProviderControllerService`

| Propiedad | Valor |
| --- | --- |
| Use Default Credentials | `false` |
| Access Key ID | `admin` |
| Secret Access Key | `password123` |

**Verifica y activa** el servicio, después vuelve al procesador.

#### Relación a crear

- `ValidateJson` → `PutS3Object` · relación: **`valid`**

Con esto queda terminado el bloque de **S3 / MinIO**.

---

### 2.7 Bloque Neo4j

Este bloque tiene **3 procesadores** (`EvaluateJsonPath` → `RouteOnAttribute` → `ExecuteGraphQuery`) y 1 servicio.

#### 2.7.1 `EvaluateJsonPath`

**Tipo de procesador:** `EvaluateJsonPath`

*Propiedades fijas:*

| Property | Value |
| --- | --- |
| Destination | `flowfile-attribute` |
| Return Type | `scalar` |
| Path Not Found Behavior | `ignore` |
| Null Value Representation | `empty string` |
| Max String Length | `20 MB` |

*Propiedades dinámicas (una por campo, botón **+**):*

| Property | Value |
| --- | --- |
| `caudal_m3s` | `$.caudal_m3s` |
| `estacion_id` | `$.estacion_id` |
| `estacion_nombre` | `$.estacion_nombre` |
| `estado` | `$.estado` |
| `id_evento` | `$.id_evento` |
| `provincia` | `$.provincia` |
| `temperatura_c` | `$.temperatura_c` |
| `timestamp` | `$.timestamp` |

**Relationships → terminate**

- [x] `failure`
- [x] `unmatched`

**Relación a crear**

- `ValidateJson` → `EvaluateJsonPath` · relación: **`valid`**

#### 2.7.2 `RouteOnAttribute`

**Tipo de procesador:** `RouteOnAttribute`

| Property | Value |
| --- | --- |
| Routing Strategy | `Route to Property name` |
| `alerta` | `${temperatura_c:toNumber():gt(36.0):or(${estado:equals('ALERTA')})}` |

**Relationships → terminate**

- [x] `unmatched`

**Relación a crear**

- `EvaluateJsonPath` → `RouteOnAttribute` · relación: **`matched`**

#### 2.7.3 `ExecuteGraphQuery`

**Tipo de procesador:** `ExecuteGraphQuery`

*Propiedades fijas:*

| Property | Value |
| --- | --- |
| Client Service | `Neo4JCypherClientService` |
| Graph Query | *(pega la consulta del bloque inferior)* |

**Valor de `Graph Query`:**

```cypher
CREATE (:EventoAlerta {
    id_evento: toInteger($id_evento),
    estacion_id: $estacion_id,
    estacion_nombre: $estacion_nombre,
    provincia: $provincia,
    temperatura_c: toFloat($temperatura_c),
    caudal_m3s: toFloat($caudal_m3s),
    estado: $estado,
    timestamp: $timestamp
})
```

*Propiedades dinámicas (parámetros de la consulta, botón **+**):*

| Property | Value |
| --- | --- |
| `caudal_m3s` | `${caudal_m3s}` |
| `estacion_id` | `${estacion_id}` |
| `estacion_nombre` | `${estacion_nombre}` |
| `estado` | `${estado}` |
| `id_evento` | `${id_evento}` |
| `provincia` | `${provincia}` |
| `temperatura_c` | `${temperatura_c}` |
| `timestamp` | `${timestamp}` |

**Relationships → terminate**

- [x] `failure`
- [x] `original`
- [x] `success`

> [!NOTE]
> `Neo4JCypherClientService` es un **servicio que hay que crear**.

#### Servicio · `Neo4JCypherClientService`

| Property | Value |
| --- | --- |
| Neo4j Connection URL | `bolt://neo4j:7687` |
| Username | `neo4j` |
| Password | `password` |
| Neo4J Max Connection Time Out (seconds) | `5 seconds` |
| Neo4J Max Connection Pool Size | `100` |
| Neo4J Max Connection Acquisition Timeout | `60 second` |
| Neo4J Idle Time Before Connection Test | `60 seconds` |
| Neo4J Max Connection Lifetime | `3600 seconds` |
| SSL Trust Chain PEM | *No value set* |

**Verifica y activa** el servicio, después vuelve al procesador.

#### Relación a crear

- `RouteOnAttribute` → `ExecuteGraphQuery` · relación: **`alerta`**

Con esto queda terminado el apartado de **Neo4j**.

---

## 3 · Crear el flujo importando el JSON

> Alternativa rápida al apartado 2: importa el flujo ya construido y solo configura las credenciales.

### 3.1 Importar el Process Group

En el canvas principal de NiFi:

1. Arrastra un **Process Group** al canvas.
2. En lugar de escribir un nombre, haz **doble clic en la casilla de nombre** y, en el explorador de archivos, selecciona **`PG_HIDROSUR.json`** (incluido en este repositorio).

### 3.2 Configurar las credenciales de los servicios

Para que funcione hay que editar los servicios externos y colocar las credenciales.

**Clic derecho en el Process Group → Controller Services**, y en cada servicio:

| Servicio | Qué hacer |
| --- | --- |
| `JsonTreeReader` | Se activa **sin cambios** (no requiere credenciales). |
| `DBCPConnectionPool` | Poner la contraseña de Postgres (ver abajo). Después activar. |
| `AWSCredentialsProviderControllerService` | Credenciales del bucket de MinIO (ver abajo). Después activar. |
| `Neo4JCypherClientService` | Solo la contraseña (ver abajo). Después activar. |

**`DBCPConnectionPool`**

| Property | Value |
| --- | --- |
| Password | `postgres123` |

**`AWSCredentialsProviderControllerService`** (bucket de MinIO)

| Propiedad | Valor |
| --- | --- |
| Use Default Credentials | `false` |
| Access Key ID | `admin` |
| Secret Access Key | `password123` |

**`Neo4JCypherClientService`**

| Property | Value |
| --- | --- |
| Password | `password` |

### 3.3 Arrancar el flujo

1. Vuelve a **NiFi Flow**: ya no debería haber ningún aviso.
2. Activa el flujo: **clic derecho → Start**.

---

## 4 · Ejecutar el generador de telemetría (Python)

Con el flujo **activado y funcionando**, lanza el script que genera los `.json`, que Apache NiFi irá procesando sobre la marcha:

```bash
python3 generador_telemetria.py
```

Para detener la ejecución: `Ctrl + C`

---

## 5 · Comprobaciones

### PostgreSQL

**1. Contar registros por estado (NORMAL / ALERTA)**

```bash
docker compose exec postgres psql -U admin -d hidrosur -c "SELECT estado, COUNT(*) AS total FROM telemetria GROUP BY estado ORDER BY estado;"
```

**2. Ver los últimos 10 registros insertados**

```bash
docker compose exec postgres psql -U admin -d hidrosur -c "SELECT id, id_evento, estacion_id, temperatura_c, caudal_m3s, estado, timestamp AS fecha_evento FROM telemetria ORDER BY id DESC LIMIT 10;"
```

### Neo4j

Accede al entorno web:

| Campo | Valor |
| --- | --- |
| URL (Browser / HTTP) | `http://localhost:7474` |
| Usuario | `neo4j` |
| Contraseña | `password` |

Consulta:

```cypher
MATCH (n:EventoAlerta) RETURN n ;
```

### MinIO

Accede al entorno web:

| Campo | Valor |
| --- | --- |
| URL (Consola Web) | `http://localhost:9001` |
| Usuario | `admin` |
| Contraseña | `password123` |

Después, selecciona el bucket **`hidrosur-telemetria`**.

---

## 6 · Acceso a servicios (credenciales)

### PostgreSQL

| Campo | Valor |
| --- | --- |
| Usuario | `admin` |
| Contraseña | `postgres123` |

### Apache NiFi

| Campo | Valor |
| --- | --- |
| URL | `https://localhost:8443/nifi` |
| Usuario | `admin` |
| Contraseña | `SuperPassword12345` |

### Neo4j

| Campo | Valor |
| --- | --- |
| URL (Browser / HTTP) | `http://localhost:7474` |
| URI (Bolt) | `bolt://localhost:7687` |
| Usuario | `neo4j` |
| Contraseña | `password` |

### MinIO

| Campo | Valor |
| --- | --- |
| URL (Consola Web) | `http://localhost:9001` |
| Endpoint (API S3 - Host) | `http://localhost:9000` |
| Endpoint (API S3 - Red Docker `bigdata`) | `http://minio:9000` |
| Usuario | `admin` |
| Contraseña | `password123` |

### Apache HBase

| Campo | Valor |
| --- | --- |
| URL (Web UI HBase Master) | `http://localhost:16010` |
| ZooKeeper (Host) | `localhost:2181` |
| ZooKeeper (Red Docker `bigdata`) | `hbase:2181` |
| Credenciales | No requiere usuario ni contraseña por defecto en esta configuración. |

---

## 7 · Parar el Docker y limpiar volúmenes

```bash
docker compose down -v
```