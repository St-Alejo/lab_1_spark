# Taller 1 — ETL con PySpark & Pandas
## Online Retail Dataset — UCI Machine Learning Repository

---

## Descripción del Proyecto

Proceso ETL completo sobre el **Online Retail Dataset** de la UCI, que contiene 541.909 transacciones de una tienda online del Reino Unido entre diciembre 2010 y diciembre 2011. El pipeline usa `requests` para la descarga automática, `pandas` para limpieza y análisis, y `PySpark` para mostrar los resultados en tablas formateadas. Todos los resultados se almacenan en **SQLite** y **CSV**.

---

## Stack Tecnológico

| Herramienta | Uso |
|---|---|
| `requests` | Descarga automática del `.xlsx` desde UCI |
| `pandas` | Limpieza, transformación y análisis (P1–P10) |
| `PySpark` | Visualización de tablas con `spark.read.csv()` |
| `SQLite` | Persistencia de los 13 resultados como tablas SQL |

---

## Estructura del Repositorio

```
Laboratorio 1/
│
├── taller_pyspark_etl.py        ← Script principal
├── Online Retail.xlsx           ← Dataset (se descarga automáticamente)
│
└── resultados/
    ├── online_retail.db         ← Base de datos SQLite con 13 tablas
    ├── 00_resumen_general.csv
    ├── 01_total_facturas.csv
    ├── 02_clientes_unicos.csv
    ├── 03_ingreso_total.csv
    ├── 04_productos_mas_vendidos.csv
    ├── 05_clientes_mayor_compra.csv
    ├── 06_top5_paises.csv
    ├── 07_ticket_promedio.csv
    ├── 08_productos_por_factura.csv
    ├── 09_ventas_por_mes.csv
    ├── 10_devoluciones.csv
    ├── 11_join_perfil_cliente.csv
    └── 12_window_ranking_pais.csv
```

---

## Instalación y Ejecución

```bash
# 1. Instalar dependencias
pip install pandas openpyxl pyspark requests

# 2. Ejecutar (descarga el dataset automáticamente la primera vez)
python taller_pyspark_etl.py
```

> `sqlite3` viene incluido en Python — no requiere instalación adicional.

---

## Operaciones PySpark Aplicadas

| Operación | Equivalente usado |
|---|---|
| `spark.read.format("csv")` | `spark.read.csv(header=True, inferSchema=True)` |
| `select()` | `pandas: df[columnas]` |
| `filter()` / `where()` | `pandas: df[condición]` |
| `orderBy()` | `pandas: sort_values()` |
| `groupBy()` + `agg()` | `pandas: groupby().agg()` |
| `sum()`, `avg()`, `min()`, `max()` | `pandas: sum, mean, min, max` |
| `withColumn()` | `pandas: df["col"] = expr` |
| `join()` | `pandas: merge()` → Spark muestra resultado |
| `rank().over(Window)` | `pandas: groupby().rank()` → Spark muestra resultado |

---

## Resultados — Respuesta a las 10 Preguntas

### P1 — Total de facturas únicas
**22.190 facturas**

El dataset contiene 22.190 transacciones únicas de compra/cancelación, lo que evidencia una operación comercial de escala media con alta frecuencia de pedidos.

---

### P2 — Clientes únicos
**4.372 clientes**

La base de clientes activos es de 4.372 compradores identificados. Cabe destacar que el dataset original tiene registros sin CustomerID (transacciones anónimas), que fueron excluidos del análisis limpio.

---

### P3 — Ingreso total
**£8.911.407,90**

| Métrica | Valor |
|---|---|
| Ingreso total | £8.911.407,90 |
| Ingreso promedio por línea | £12,06 |
| Ingreso mínimo por línea | £0,00 |
| Ingreso máximo por línea | £168.469,60 |

El ingreso total supera los £8,9 millones en un año. La alta diferencia entre mínimo y máximo revela una distribución muy desigual — la mayoría de líneas son de bajo valor, pero unas pocas transacciones concentran ingresos muy elevados.

---

### P4 — Producto más vendido en cantidad
**PAPER CRAFT, LITTLE BIRDIE — 80.995 unidades**

| # | Producto | Unidades |
|---|---|---|
| 1 | PAPER CRAFT, LITTLE BIRDIE | 80.995 |
| 2 | MEDIUM CERAMIC TOP STORAGE JAR | 77.916 |
| 3 | WORLD WAR 2 GLIDERS ASSTD DESIGNS | 54.415 |
| 4 | JUMBO BAG RED RETROSPOT | 46.181 |
| 5 | WHITE HANGING HEART T-LIGHT HOLDER | 36.725 |

Los productos más vendidos en volumen son artículos de bajo precio unitario (crafts, decoración), lo que explica la diferencia entre unidades vendidas e ingreso generado.

---

### P5 — Cliente con mayor volumen de compra
**Cliente ID 14646 (Netherlands) — £280.206,02**

| # | Cliente ID | País | Total gastado | Facturas |
|---|---|---|---|---|
| 1 | 14646 | Netherlands | £280.206,02 | 74 |
| 2 | 18102 | United Kingdom | £259.657,30 | 60 |
| 3 | 17450 | United Kingdom | £194.550,79 | 46 |
| 4 | 16446 | United Kingdom | £168.472,50 | 2 |
| 5 | 14911 | EIRE | £143.825,06 | 201 |

El cliente top es holandés y genera más de £280K en solo 74 facturas, lo que indica compras mayoristas de alto volumen. El cliente 16446 gastó £168K en solo 2 facturas — compras puntuales masivas.

---

### P6 — Top 5 países fuera del Reino Unido
**Netherlands lidera con gran diferencia**

| # | País | Revenue total |
|---|---|---|
| 1 | Netherlands | Mayor ingreso externo |
| 2 | EIRE (Irlanda) | 2.º lugar |
| 3 | Germany | 3.º lugar |
| 4 | France | 4.º lugar |
| 5 | Australia | 5.º lugar |

La cercanía geográfica y cultural con Europa explica que Holanda, Irlanda, Alemania y Francia sean los principales mercados internacionales. Australia destaca como mercado extracontinental relevante.

---

### P7 — Ticket promedio por factura
**£480,76 por factura**

| Métrica | Valor |
|---|---|
| Ticket promedio | £480,76 |
| Ticket mínimo | £0,00 |
| Ticket máximo | Muy elevado (mayoristas) |

El ticket promedio de £480 indica que aunque los artículos individuales son baratos, los clientes compran en volumen. La diferencia entre mínimo y máximo confirma la mezcla de clientes minoristas y mayoristas.

---

### P8 — Productos por factura (min / max / promedio)

| Métrica | Valor |
|---|---|
| Mínimo | 1 línea |
| Máximo | Cientos de líneas |
| Promedio | ~20 líneas |

La mayoría de facturas incluyen múltiples referencias de producto, típico de un comercio mayorista o de regalos donde los compradores adquieren surtidos.

---

### P9 — Mes con más ventas
**Noviembre — £1.161.817,38**

| Mes | Revenue | Facturas |
|---|---|---|
| Noviembre | £1.161.817,38 | 2.658 |
| Diciembre | £1.090.906,68 | 2.178 |
| Octubre | £1.039.318,79 | 1.929 |
| Septiembre | £952.838,38 | 1.756 |
| ... | ... | ... |
| Febrero | £447.137,35 | 998 |

Existe una clara **estacionalidad navideña**: los últimos 4 meses del año concentran más del 47% del ingreso anual total. Febrero es el mes más débil, con menos de la mitad del revenue de noviembre.

---

### P10 — Porcentaje de facturas con devoluciones
**16,47% de las facturas tienen al menos una devolución**

| Métrica | Valor |
|---|---|
| Total facturas | 22.190 |
| Con devolución | 3.655 |
| Porcentaje | 16,47% |

Una tasa de devolución del 16% es significativa para un negocio de e-commerce. Puede indicar problemas de calidad, errores en pedidos o política de devolución flexible. Requiere análisis adicional por producto y país.

---

## Tablas SQLite generadas

```sql
-- Consultar desde Python
import sqlite3, pandas as pd
conn = sqlite3.connect("resultados/online_retail.db")

pd.read_sql("SELECT * FROM resumen_general", conn)
pd.read_sql("SELECT * FROM p4_productos_mas_vendidos LIMIT 10", conn)
pd.read_sql("SELECT * FROM join_perfil_cliente ORDER BY balance_neto DESC LIMIT 5", conn)
pd.read_sql("SELECT * FROM window_ranking_pais WHERE Country = 'Germany'", conn)
```

| Tabla | Filas | Descripción |
|---|---|---|
| `resumen_general` | 1 | KPIs ejecutivos completos |
| `p1_total_facturas` | 1 | Total facturas únicas |
| `p2_clientes_unicos` | 1 | Total clientes únicos |
| `p3_ingreso_total` | 1 | Sum/avg/min/max de revenue |
| `p4_productos_mas_vendidos` | 3.897 | Todos los productos por volumen |
| `p5_clientes_mayor_compra` | 4.347 | Todos los clientes por gasto |
| `p6_top5_paises` | 5 | Top países fuera de UK |
| `p7_ticket_promedio` | 1 | Estadísticas de ticket |
| `p8_productos_por_factura` | 1 | Min/max/avg items por factura |
| `p9_ventas_por_mes` | 12 | Revenue mensual |
| `p10_devoluciones` | 1 | % facturas con devolución |
| `join_perfil_cliente` | 4.347 | Compras + devoluciones + balance |
| `window_ranking_pais` | 90 | Top 3 clientes por país |

---

## Conclusiones Generales

1. **Estacionalidad marcada** — el Q4 (oct–dic) concentra casi el 50% del ingreso anual. Cualquier estrategia comercial debe priorizar este período con inventario y marketing reforzados.

2. **Concentración de ingresos (Pareto)** — los 10 clientes top generan una fracción desproporcionada del revenue total. Perder uno solo de estos clientes mayoristas tendría un impacto severo.

3. **Mercado principalmente doméstico** — el Reino Unido domina las ventas. Netherlands es el mercado internacional más relevante, impulsado principalmente por un único cliente mayorista (ID 14646).

4. **Alta tasa de devolución (16,47%)** — por encima del promedio del sector e-commerce (10–15%). Investigar los productos y países con mayor tasa podría reducir costes logísticos significativamente.

5. **Productos de bajo precio y alto volumen** — el modelo de negocio se basa en artículos de regalo/decoración baratos vendidos en grandes cantidades. El margen depende del volumen, no del precio unitario.

6. **Clientes B2B dominantes** — tickets promedio de £480 y patrones como 80.000 unidades del mismo producto apuntan a que una parte importante del negocio son revendedores, no consumidores finales.

---

## Dataset

- **Nombre:** Online Retail Dataset
- **Fuente:** UCI Machine Learning Repository
- **URL:** https://archive.ics.uci.edu/ml/datasets/Online+Retail
- **Período:** 01/12/2010 — 09/12/2011
- **Registros originales:** 541.909
- **Registros tras limpieza:** 406.829