# StreamForge

**Motor de pipelines de datos con linaje a nivel de campo, control de calidad y reanudación desde checkpoints.**
Defines el pipeline en YAML; StreamForge construye el DAG, ejecuta en paralelo los pasos independientes, evalúa reglas de calidad antes de escribir y registra de dónde viene cada campo.

[![CI](https://github.com/JunalChowdhuryG/Stream-Forge/actions/workflows/ci.yml/badge.svg)](https://github.com/JunalChowdhuryG/Stream-Forge/actions)
![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.3-6DB33F?logo=spring-boot)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-3.6-231F20?logo=apache-kafka)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## Resultados en una mirada

Medidos con un benchmark incluido en el repo (conector CSV, checkpoints en memoria, sin Docker). Mediana de 4 corridas completas; entre paréntesis, el rango. Detalles en [Benchmarks](#7-benchmarks).

| Qué se midió | Resultado |
|---|---|
| Throughput CSV → CSV | **1.1 M filas/s** con 100 000 filas (1.0 a 1.2 M) y **1.4 M filas/s** con 500 000 (1.2 a 1.4 M) |
| Paralelismo del DAG (8 ramas independientes) | **≈ 1.9x** con 8 hilos (1.5 a 2.6x) |
| Precisión de las reglas de calidad (anomalías inyectadas) | **exacta**: 1 000 de 1 000 fuera de rango y 2 000 de 2 000 correos mal formados |
| Reanudación tras una falla en 1 de 8 ramas | **14 de 16 pasos saltados** |
| Costo de 4 reglas de calidad + reporte HTML | ≈ 100 ms sobre 100 000 filas (93 a 110 ms) |
| Construir y ordenar un DAG de 10 000 pasos | **5 ms** |
| Pruebas automáticas | **103** (unitarias, property-based, integración y 6 de caos), todas en el CI |

> Entorno: Windows 11, Intel Core i5-12500H (16 hilos), 16 GB de RAM, Java 21. Los números dependen mucho de la máquina; el benchmark se puede ejecutar con un comando.

---

## Tabla de contenidos

1. [El problema](#1-el-problema)
2. [La solución](#2-la-solución)
3. [Cómo funciona, paso a paso](#3-cómo-funciona-paso-a-paso)
4. [API REST](#4-api-rest)
5. [Observabilidad](#5-observabilidad)
6. [Pruebas y calidad del código](#6-pruebas-y-calidad-del-código)
7. [Benchmarks](#7-benchmarks)
8. [Inicio rápido](#8-inicio-rápido)
9. [Configuración](#9-configuración)
10. [Estructura del repositorio](#10-estructura-del-repositorio)
11. [Limitaciones conocidas y próximos pasos](#11-limitaciones-conocidas-y-próximos-pasos)
12. [Decisiones de diseño](#12-decisiones-de-diseño)

---

## 1. El problema

Los pipelines de datos en producción degradan su calidad en silencio. Un campo que empezó con un 2 % de nulos puede llegar al 40 % sin que nadie lo note. Cuando por fin se detecta, hay semanas de datos corruptos y nadie sabe qué transformación introdujo el problema. Y cuando un pipeline largo falla en el último paso, la única opción suele ser repetirlo todo.

## 2. La solución

StreamForge es un motor que ejecuta pipelines definidos en YAML y se ocupa de tres cosas:

- **Calidad:** evalúa reglas sobre los datos *antes* de escribirlos y puede detener el pipeline si caen por debajo de un umbral.
- **Linaje:** registra de qué campos de origen sale cada campo de destino, y permite preguntar qué se rompe si cambia uno.
- **Resiliencia:** guarda un checkpoint por paso, reintenta fallos transitorios y puede reanudar una ejecución sin repetir las ramas que ya terminaron.

```mermaid
flowchart TD
    Y["YAML del pipeline"] --> B["DAGBuilder"]
    B --> S["TopologicalSorter - algoritmo de Kahn"]
    S --> E["PipelineExecutor<br/>nivel por nivel, hilos virtuales"]
    E --> X["StepExecutor"]
    X --> C["Conectores<br/>CSV, JSON, PostgreSQL, Kafka"]
    X --> Q["QualityRuleEngine<br/>reporte HTML por paso"]
    E --> L["LineageRecorder<br/>grafo campo a campo"]
    X --> K["CheckpointManager<br/>reanudación"]
    L --> P[("PostgreSQL<br/>ejecuciones, linaje, checkpoints")]
    K --> P
```

Está organizado en cuatro módulos Maven:

| Módulo | Descripción |
|---|---|
| `streamforge-core` | DAG, FSM, linaje y checkpoints. Sin dependencias de framework |
| `streamforge-quality` | Reglas de calidad y generación del reporte HTML |
| `streamforge-connectors` | Conectores CSV, JSON, PostgreSQL y Kafka |
| `streamforge-engine` | Aplicación Spring Boot: ejecutor, persistencia en PostgreSQL, API REST y métricas |

---

## 3. Cómo funciona, paso a paso

### 3.1 El pipeline como YAML

Cada paso declara su tipo (`SOURCE`, `TRANSFORM` o `SINK`), el conector, su configuración, de qué pasos depende y qué dataset produce. Fragmento del ejemplo incluido, [`pipelines/orders-daily-etl.yml`](pipelines/orders-daily-etl.yml):

```yaml
- id: extract-orders
  type: SOURCE
  connector: postgres
  config:
    query: "SELECT id, customer_id, total_amount, status, created_at FROM demo.orders WHERE DATE(created_at) = :date"
  output: orders_raw

- id: filter-valid-orders
  type: TRANSFORM
  transform: filter
  depends_on: [join-orders-customers]
  input: orders_enriched
  config:
    condition: "status != 'CANCELLED' AND total_amount > 0"
  output: orders_valid

- id: load-warehouse
  type: SINK
  connector: postgres
  depends_on: [filter-valid-orders]
  input: orders_valid
  config: { table: demo.orders_warehouse, mode: UPSERT, key: id }
  quality:
    threshold: 0.75
    rules:
      - field: email
        checks:
          - type: REGEX
            pattern: "^[^@\\s]+@[^@\\s]+$"
```

Los parámetros de la ejecución (por ejemplo `date`) reemplazan los `:nombre` de las consultas y se enlazan como parámetros del `PreparedStatement`, no se concatenan en el SQL.

### 3.2 Del YAML al orden de ejecución

`DAGBuilder` convierte las dependencias en un grafo, detecta ciclos y `TopologicalSorter` lo ordena con el algoritmo de Kahn en **niveles**: los pasos de un mismo nivel no dependen entre sí y pueden correr a la vez.

```mermaid
flowchart LR
    subgraph N1["Nivel 1 - en paralelo"]
        A["extract-orders"]
        B["extract-customers"]
    end
    subgraph N2["Nivel 2"]
        C["join-orders-customers"]
    end
    subgraph N3["Nivel 3"]
        D["filter-valid-orders"]
    end
    subgraph N4["Nivel 4 - en paralelo"]
        E["load-warehouse"]
        F["load-kafka"]
    end
    A --> C
    B --> C
    C --> D
    D --> E
    D --> F
```

Con más de un paso en un nivel, el ejecutor usa un pool de **hilos virtuales** (Java 21) limitado por `maxConcurrentSteps`. Un solo paso se ejecuta directamente. Si algún paso de un nivel falla, el pipeline se detiene al terminar ese nivel.

### 3.3 Máquinas de estados

El ciclo de vida del pipeline y el de cada paso están modelados como FSM con transiciones validadas; una transición no válida lanza una excepción.

```mermaid
stateDiagram-v2
    direction LR
    state "Pipeline" as P {
        [*] --> CREATED
        CREATED --> VALIDATED
        VALIDATED --> RUNNING
        RUNNING --> COMPLETED
        RUNNING --> FAILED
        FAILED --> RESUMING
        RESUMING --> RUNNING
    }
```

```mermaid
stateDiagram-v2
    direction LR
    [*] --> PENDING
    PENDING --> RUNNING
    PENDING --> SKIPPED
    RUNNING --> COMPLETED
    RUNNING --> FAILED
```

### 3.4 Calidad antes de escribir

En los pasos `SINK`, el motor evalúa las reglas sobre el lote *antes* de escribirlo:

```mermaid
flowchart TD
    I["Lote a escribir"] --> R["Evaluar reglas por campo"]
    R --> H["Generar reporte HTML"]
    H --> T{"¿Cumple el umbral<br/>en todos los campos?"}
    T -->|"sí"| W["Escribir en el destino"]
    T -->|"no y failOnThresholdBreached=true"| A["Abortar el paso<br/>sin reintentar"]
```

| Regla | Qué comprueba |
|---|---|
| `NOT_NULL` | El campo no tiene nulos |
| `RANGE` | El valor numérico está en `[min, max]` |
| `UNIQUE` | No hay duplicados en el campo dentro del lote |
| `REGEX` | El valor cumple la expresión regular |
| `FRESHNESS` | El timestamp no supera `max_age_hours` |

El reporte HTML se escribe en `streamforge-engine/reports/quality/` (propiedad `streamforge.quality.reportOutputDir`). Con un umbral de `0.95`, el pipeline de ejemplo se detiene, porque uno de los cinco correos de prueba es inválido; con `0.75` continúa.

Un paso de escritura que **rechaza filas** también falla, salvo que se tolere explícitamente con `max_rejected_ratio` en su configuración.

### 3.5 Checkpoints y reanudación

Tras completar cada paso se guarda un checkpoint en PostgreSQL. `POST /pipelines/{id}/resume/{executionId}` vuelve a ejecutar el pipeline con el mismo `executionId`.

Los checkpoints guardan **qué pasos terminaron, no sus datos**. Por eso la regla es: un paso con checkpoint solo se salta si **ningún paso pendiente necesita su salida**; si la necesita, se vuelve a ejecutar.

```mermaid
flowchart LR
    subgraph ramas["8 ramas independientes (1 falló)"]
        R0["read-0 y write-0<br/>saltados"]
        R1["read-1 y write-1<br/>saltados"]
        R3["read-3 se vuelve a ejecutar<br/>write-3 se ejecuta"]
    end
```

- En ramas independientes, solo se rehace la que falló: 14 de 16 pasos saltados en el benchmark.
- En una cadena lineal (leer, filtrar, escribir) que falla al final, hay que recalcular todo; funciona, pero no ahorra tiempo.

### 3.6 Reintentos

Los pasos se reintentan con espera exponencial (`retryMaxAttempts` 5, de 1 s hasta 30 s). Los errores deterministas **no** se reintentan: configuración inválida, entrada que falta, calidad bajo el umbral o filas rechazadas.

### 3.7 Linaje a nivel de campo

`LineageRecorder` registra, por cada paso, qué campos de origen producen cada campo de destino y guarda el grafo en PostgreSQL. Se puede consultar el **impacto** (qué campos dependen de uno) y el **origen** (de dónde viene) a través de la [API](#4-api-rest).

### 3.8 Conectores y transformaciones

| Conector | Lectura | Escritura |
|---|---|---|
| CSV | sí | sí |
| JSON | sí | sí |
| PostgreSQL | `query` o `table` | `INSERT` o `UPSERT` con `ON CONFLICT` |
| Kafka | consume un tópico | publica en un tópico |

Transformaciones implementadas: `filter` (condiciones `campo operador literal` con `AND` y `OR`; operadores `= != <> > >= < <=`) y `join` (interno, por una columna común).

---

## 4. API REST

| Método y ruta | Qué hace |
|---|---|
| `POST /pipelines/{id}/execute` | Ejecuta un pipeline. Cuerpo: `{"parameters": {"date": "2026-01-15"}}` |
| `POST /pipelines/{id}/resume/{execId}` | Reanuda una ejecución fallida |
| `GET /executions/{execId}` | Resultado de una ejecución |
| `GET /lineage/impact/{dataset}/{field}` | Qué campos dependen de este |
| `GET /lineage/origin/{dataset}/{field}` | De qué campos de origen viene |
| `GET /executions/{execId}/lineage` | Grafo de linaje de una ejecución |
| `POST /admin/validate` | Marcador de posición: aún no valida |
| `GET /admin/connectors/health` | Respuesta fija: aún no comprueba conectores |

Cada ejecución se registra en la tabla `pipeline_executions` (estado, parámetros, mensaje de error).

---

## 5. Observabilidad

Métricas de Prometheus (Micrometer) en `/actuator/prometheus`:

| Métrica | Qué mide |
|---|---|
| `streamforge.pipeline.executions.total` | Ejecuciones de pipelines por estado |
| `streamforge.pipeline.duration.ms` | Duración de los pipelines |
| `streamforge.step.executions.total` | Ejecuciones de pasos |
| `streamforge.step.duration.ms` | Duración de los pasos |
| `streamforge.rows.processed.total` | Filas leídas y escritas |
| `streamforge.rows.rejected.total` | Filas rechazadas |
| `streamforge.quality.failure.rate` | Tasa de fallo de calidad por campo |
| `streamforge.checkpoints.total` | Checkpoints guardados y reanudaciones |
| `streamforge.lineage.nodes.total` | Nodos del grafo de linaje |
| `streamforge.connector.errors.total` | Errores de conectores |
| `streamforge.schema.drifts.total` | Cambios de esquema detectados |

El dashboard de Grafana "StreamForge - Overview" se aprovisiona solo e incluye ocho paneles: ejecuciones por minuto, duración de pipelines y de pasos, filas procesadas y rechazadas, fallos de calidad por campo, checkpoints frente a reanudaciones y errores de conectores. Prometheus trae tres alertas: tasa alta de fallos de pipelines, calidad degradada y latencia alta de pasos.

---

## 6. Pruebas y calidad del código

**103 pruebas automáticas** que se ejecutan en el CI con `mvn verify`:

| Tipo | Qué cubren |
|---|---|
| Unitarias | DAG, ordenamiento de Kahn, FSM, linaje, reglas de calidad, condición del filtro |
| Property-based (jqwik) | DAG y reglas de calidad con entradas generadas |
| Integración (Testcontainers) | Conectores, PostgreSQL, Kafka y el ejecutor completo |
| Caos (6) | Dependencia cíclica, llegada tardía, deriva de esquema, degradación de calidad, ejecución paralela y reanudación desde checkpoint |
| Reanudación | Cadena lineal, ramas independientes y ejecución ya terminada |

```bash
mvn verify                       # todo (requiere Docker)
mvn test -pl streamforge-core    # unitarias, sin Docker
```

---

## 7. Benchmarks

El arnés vive en `streamforge-engine/src/test/.../benchmark/PipelineBenchmark.java`. No se ejecuta en el CI. Usa el conector CSV y checkpoints en memoria, así que mide el motor, no la base de datos.

```bash
mvn test -pl streamforge-engine -Dtest=PipelineBenchmark
```

Genera `streamforge-engine/target/benchmark-report.md`. Resultados de cuatro corridas completas, con la máquina en reposo:

| Medida | Mediana | Rango |
|---|---|---|
| Throughput, 100 000 filas | 1.11 M filas/s | 1.02 a 1.22 M |
| Throughput, 500 000 filas | 1.37 M filas/s | 1.17 a 1.42 M |
| 4 reglas de calidad + reporte HTML, sobre 100 000 filas | +102 ms | +93 a +110 ms |
| Aceleración con 8 hilos (8 ramas) | 1.9x | 1.5 a 2.6x |
| Precisión de las reglas | 1 000/1 000 y 2 000/2 000 | exacta |
| Ordenar un DAG de 10 000 pasos | 5 ms | 4 a 7 ms |
| Reanudación: pasos saltados | 14 de 16 | fijo |

Cosas que conviene saber al leer estas cifras:

- Son tiempos de decenas a cientos de milisegundos: varían bastante entre corridas, por eso se publica el rango.
- El filtro cuesta entre 1 y 25 ms sobre 100 000 filas, dentro del ruido de medición.
- La aceleración se queda entre 1.5x y 2.6x con 8 hilos. No se midió la causa; las sospechas son la lectura y escritura de CSV, el recolector de basura y la barrera entre niveles.
- Con **1 000 000 de filas** el benchmark agota la memoria (heap de 4 GiB): cada dataset se carga entero en memoria como mapas por fila.

---

## 8. Inicio rápido

**Requisitos:** Docker Desktop, Java 21 y Maven 3.9+.

```bash
# 1. Infraestructura: PostgreSQL (con datos de ejemplo), Kafka, Prometheus y Grafana
docker compose -f docker/docker-compose.yml up -d

# 2. Compilar e instalar los módulos
mvn install -DskipTests

# 3. Arrancar el motor
mvn spring-boot:run -pl streamforge-engine
```

En otra terminal, ejecuta el pipeline de ejemplo (PowerShell; guarda el cuerpo en un archivo para evitar problemas de comillas):

```powershell
'{"parameters":{"date":"2026-01-15"}}' | Out-File -Encoding ascii body.json
curl.exe -s -X POST -H "Content-Type: application/json" --data "@body.json" http://localhost:8080/pipelines/orders-daily-etl/execute
```

En bash:

```bash
curl -X POST http://localhost:8080/pipelines/orders-daily-etl/execute \
  -H 'Content-Type: application/json' -d '{"parameters":{"date":"2026-01-15"}}'
```

Resultado esperado: estado `COMPLETED` y cinco pedidos en `demo.orders_warehouse` (el 105 está `CANCELLED` y el 107 es de otro día, así que quedan fuera):

```bash
docker exec streamforge-postgres psql -U streamforge -d streamforge \
  -c "select id,status,name from demo.orders_warehouse order by id"
```

Se genera además un reporte de calidad en `streamforge-engine/reports/quality/`.

| Servicio | Puerto | Descripción |
|---|---|---|
| Motor y API | 8080 | API REST |
| PostgreSQL | 5432 | Metadatos, linaje, checkpoints y datos de ejemplo (esquema `demo`) |
| Kafka | 9092 | Broker de streaming |
| Prometheus | 9090 | Métricas |
| Grafana | 3000 | Dashboards (`admin` / `admin`) |

---

## 9. Configuración

Propiedades principales de `streamforge-engine/src/main/resources/application.yml` (prefijo `streamforge`):

| Propiedad | Por defecto | Efecto |
|---|---|---|
| `execution.maxConcurrentSteps` | `20` | Hilos máximos para pasos de un mismo nivel |
| `execution.retryMaxAttempts` | `5` | Reintentos por paso (solo fallos transitorios) |
| `execution.retryInitialDelayMs` / `retryMaxDelayMs` | `1000` / `30000` | Espera exponencial entre reintentos |
| `quality.failOnThresholdBreached` | `true` | Aborta el paso si la calidad cae bajo el umbral |
| `quality.reportOutputDir` | `reports/quality` | Carpeta del reporte HTML |
| `pipelinesDir` | `pipelines` | Carpeta de los YAML (se busca también en `../pipelines`) |

Otras propiedades declaradas en el archivo, como `stepTimeoutSeconds` o `maxConcurrentPipelines`, están reservadas y todavía no modifican el comportamiento.

---

## 10. Estructura del repositorio

```
Stream-Forge/
├── streamforge-core/         # DAG, FSM, linaje, checkpoints
├── streamforge-quality/      # reglas de calidad y reporte HTML
├── streamforge-connectors/   # CSV, JSON, PostgreSQL, Kafka
├── streamforge-engine/       # Spring Boot: ejecutor, API REST, persistencia, métricas
├── pipelines/                # YAML de ejemplo
├── docker/                   # compose, datos de ejemplo, Prometheus y Grafana
├── docs/adr/                 # decisiones de diseño
└── .github/workflows/ci.yml  # integración continua
```

---

## 11. Limitaciones conocidas y próximos pasos

| Limitación | Detalle |
|---|---|
| Los datasets caben en memoria | Cada lote se carga entero como mapas por fila; con 1 M de filas y 5 columnas se agota un heap de 4 GiB |
| Los checkpoints no guardan datos | La reanudación recalcula los pasos cuya salida se necesita. Persistir resultados intermedios permitiría ahorrar más |
| Solo dos transformaciones | `filter` y `join` (interno). No hay agregaciones ni selección de columnas |
| Reglas declaradas sin implementar | `REFERENTIAL` y `DISTRIBUTION` existen en el modelo, pero no tienen evaluador |
| Endpoints de administración de relleno | `/admin/validate` y `/admin/connectors/health` devuelven respuestas fijas |
| Historial de ejecuciones en memoria | El detalle de `GET /executions/{id}` se guarda en un mapa en memoria; el estado final sí se persiste en `pipeline_executions` |
| Sin autenticación | La API REST no exige credenciales |
| Condiciones del filtro limitadas | Sin paréntesis ni funciones |
| Benchmarks sin PostgreSQL ni Kafka | Miden el motor con CSV; los conectores de base de datos y mensajería no se midieron |
| Sin reintento selectivo de filas | Un paso de escritura que rechaza filas falla entero |

**Próximos pasos:** persistir resultados intermedios para una reanudación que ahorre tiempo en cadenas largas, procesamiento por lotes para datasets mayores que la memoria, más transformaciones y medir los conectores contra PostgreSQL y Kafka.

---

## 12. Decisiones de diseño

- [ADR-01: DAG vs ejecución secuencial](docs/adr/ADR-01-dag-vs-secuencial.md)
- [ADR-02: linaje por campo vs por tabla](docs/adr/ADR-02-lineage-field-vs-table.md)
- [ADR-03: checkpoint por etapa vs transacción global](docs/adr/ADR-03-checkpoint-vs-transaction.md)

---

**Autor:** Junal Chowdhury · [GitHub](https://github.com/JunalChowdhuryG) · Licencia MIT