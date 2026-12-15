# Resultados de StreamForge

- Fecha: 2026-12-14T11:53:30
- Java 21.0.5 | Windows 11 | 16 hilos | heap maximo 4002 MiB
- Conector CSV, checkpoints en memoria, sin linaje ni metricas (no requiere Docker)
- Cada medida es la mediana de 3 ejecuciones tras una de calentamiento

## 1. Throughput CSV -> CSV

| Filas | Tiempo (ms) | Filas leidas por segundo |
|---|---|---|
| 100 000 | 90 | 1 111 111 |
| 500 000 | 426 | 1 173 708 |

## 2. Costo del filtro y de la calidad (100 000 filas)

| Pipeline | Tiempo (ms) | Sobrecarga frente al base |
|---|---|---|
| Base: leer y escribir | 56 | - |
| Con filtro (status y monto) | 62 | +10.7 % |
| Con 4 reglas de calidad + reporte HTML | 166 | +196.4 % |

## 3. Paralelismo del DAG (8 ramas independientes de 100 000 filas)

| Hilos maximos | Tiempo (ms) | Aceleracion |
|---|---|---|
| 1 | 688 | 1.00x |
| 2 | 444 | 1.55x |
| 4 | 350 | 1.97x |
| 8 | 408 | 1.69x |

## 4. Reanudacion desde checkpoint (8 ramas de 100 000 filas, falla una sola)

| Medida | Valor |
|---|---|
| Primera ejecucion (falla la escritura de una rama) | 400 ms, estado FAILED |
| Reanudacion con el mismo executionId | 313 ms, estado COMPLETED, pasos saltados: 14 de 16 |
| Ejecucion completa desde cero | 369 ms |
| Tiempo de la reanudacion frente a empezar de cero | -15.2 % |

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
| 10 000 | 4 |

