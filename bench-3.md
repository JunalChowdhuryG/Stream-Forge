# Resultados de StreamForge

- Fecha: 2026-12-14T11:53:45
- Java 21.0.5 | Windows 11 | 16 hilos | heap maximo 4002 MiB
- Conector CSV, checkpoints en memoria, sin linaje ni metricas (no requiere Docker)
- Cada medida es la mediana de 3 ejecuciones tras una de calentamiento

## 1. Throughput CSV -> CSV

| Filas | Tiempo (ms) | Filas leidas por segundo |
|---|---|---|
| 100 000 | 98 | 1 020 408 |
| 500 000 | 351 | 1 424 501 |

## 2. Costo del filtro y de la calidad (100 000 filas)

| Pipeline | Tiempo (ms) | Sobrecarga frente al base |
|---|---|---|
| Base: leer y escribir | 46 | - |
| Con filtro (status y monto) | 47 | +2.2 % |
| Con 4 reglas de calidad + reporte HTML | 141 | +206.5 % |

## 3. Paralelismo del DAG (8 ramas independientes de 100 000 filas)

| Hilos maximos | Tiempo (ms) | Aceleracion |
|---|---|---|
| 1 | 572 | 1.00x |
| 2 | 421 | 1.36x |
| 4 | 272 | 2.10x |
| 8 | 284 | 2.01x |

## 4. Reanudacion desde checkpoint (8 ramas de 100 000 filas, falla una sola)

| Medida | Valor |
|---|---|
| Primera ejecucion (falla la escritura de una rama) | 282 ms, estado FAILED |
| Reanudacion con el mismo executionId | 112 ms, estado COMPLETED, pasos saltados: 14 de 16 |
| Ejecucion completa desde cero | 279 ms |
| Tiempo de la reanudacion frente a empezar de cero | -59.9 % |

> Un paso se salta solo si ningun paso pendiente necesita su salida (los checkpoints no guardan datos).
> En una cadena lineal que falla al final no hay ahorro; en ramas independientes si.

## 5. Precision de las reglas de calidad (100 000 filas con anomalias inyectadas)

| Regla | Inyectadas | Detectadas | Resultado |
|---|---|---|---|
| RANGE sobre total_amount | 1000 | 1000 | exacto |
| REGEX sobre email | 2000 | 2000 | exacto |

## 6. Construccion y ordenamiento topologico del DAG

| Pasos | Construir + ordenar (ms) |
|---|---|
| 1 000 | 1 |
| 10 000 | 5 |

