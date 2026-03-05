# ============================================================
# TALLER 1 - ETL: requests + pandas + PySpark + SQLite
# pip install pandas openpyxl pyspark requests
# sqlite3 viene incluido en Python — no requiere instalación
# ============================================================

import os
import sqlite3
import requests
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

os.makedirs("resultados", exist_ok=True)
DB_PATH = "resultados/online_retail.db"

# ============================================================
# 1. DESCARGA AUTOMÁTICA — requests
# ============================================================
URL     = "https://archive.ics.uci.edu/ml/machine-learning-databases/00352/Online%20Retail.xlsx"
ARCHIVO = "Online Retail.xlsx"

if os.path.exists(ARCHIVO):
    print(f"✅ '{ARCHIVO}' ya existe — se omite descarga")
else:
    print("⬇️  Descargando dataset desde UCI...")
    r = requests.get(URL, timeout=120, stream=True)
    r.raise_for_status()
    total = int(r.headers.get("content-length", 0))
    descargado = 0
    with open(ARCHIVO, "wb") as f:
        for chunk in r.iter_content(chunk_size=8192):
            f.write(chunk)
            descargado += len(chunk)
            if total:
                print(f"\r   {descargado/total*100:.1f}%  ({descargado//1024} KB)", end="")
    print(f"\n✅ Descarga completa")

# ============================================================
# 2. LECTURA Y LIMPIEZA — pandas
# ============================================================
print("\n📂 Cargando y limpiando con pandas...")
df = pd.read_excel(ARCHIVO)
df.columns = df.columns.str.strip()
df = df.dropna(subset=["CustomerID", "Quantity", "UnitPrice"])
df["CustomerID"] = df["CustomerID"].astype(int).astype(str)
df["Revenue"]    = (df["Quantity"] * df["UnitPrice"]).round(2)
df["Month"]      = pd.to_datetime(df["InvoiceDate"], dayfirst=True).dt.month
df["MonthName"]  = pd.to_datetime(df["InvoiceDate"], dayfirst=True).dt.strftime("%B")

v = df[df["Quantity"] > 0].copy()
d = df[df["Quantity"] < 0].copy()
print(f"✅ {len(df):,} filas | ventas: {len(v):,} | devoluciones: {len(d):,}\n")

# ============================================================
# 3. HELPER SQLite — guarda CSV + tabla SQL con su esquema
# ============================================================
conn = sqlite3.connect(DB_PATH)

def guardar(frame, nombre_csv, tabla_sql, descripcion=""):
    """Guarda en CSV y en SQLite con esquema limpio."""
    frame.to_csv(f"resultados/{nombre_csv}.csv", index=False, encoding="utf-8-sig")
    frame.to_sql(tabla_sql, conn, if_exists="replace", index=False)
    filas = len(frame)
    cols  = list(frame.columns)
    print(f"  ✅ [{tabla_sql}] — {filas} fila(s) | columnas: {cols}")
    if descripcion:
        print(f"     📌 {descripcion}")

print("💾 Guardando resultados en SQLite y CSV...\n")

# ============================================================
# 4. ANÁLISIS — pandas + guardar en SQLite
# ============================================================

# ── P1: Total facturas ───────────────────────────────────────
total_fact = int(df["InvoiceNo"].nunique())
guardar(
    pd.DataFrame({"total_facturas": [total_fact]}),
    "01_total_facturas", "p1_total_facturas",
    "Número total de facturas únicas en el dataset"
)

# ── P2: Clientes únicos ──────────────────────────────────────
total_cli = int(df["CustomerID"].nunique())
guardar(
    pd.DataFrame({"clientes_unicos": [total_cli]}),
    "02_clientes_unicos", "p2_clientes_unicos",
    "Número de clientes únicos con al menos una compra"
)

# ── P3: Ingreso total ────────────────────────────────────────
guardar(
    pd.DataFrame({
        "ingreso_total":    [round(v["Revenue"].sum(), 2)],
        "ingreso_promedio": [round(v["Revenue"].mean(), 2)],
        "ingreso_minimo":   [round(v["Revenue"].min(), 2)],
        "ingreso_maximo":   [round(v["Revenue"].max(), 2)],
    }),
    "03_ingreso_total", "p3_ingreso_total",
    "Ingreso total = sum(Quantity * UnitPrice) solo ventas positivas"
)

# ── P4: Producto más vendido ─────────────────────────────────
p4 = (v.groupby(["StockCode","Description"], as_index=False)
       .agg(cantidad_total=("Quantity","sum"), revenue_total=("Revenue","sum"))
       .sort_values("cantidad_total", ascending=False))
guardar(p4, "04_productos_mas_vendidos", "p4_productos_mas_vendidos",
        f"Producto top: {p4.iloc[0]['Description']} ({int(p4.iloc[0]['cantidad_total']):,} unidades)")

# ── P5: Cliente con mayor compra ─────────────────────────────
p5 = (v.groupby(["CustomerID","Country"], as_index=False)
       .agg(total_gastado=("Revenue","sum"), unidades=("Quantity","sum"),
            num_facturas=("InvoiceNo","nunique"))
       .sort_values("total_gastado", ascending=False))
guardar(p5, "05_clientes_mayor_compra", "p5_clientes_mayor_compra",
        f"Cliente top: ID {p5.iloc[0]['CustomerID']} — £{p5.iloc[0]['total_gastado']:,.2f}")

# ── P6: Top 5 países fuera de UK ─────────────────────────────
p6 = (v[v["Country"] != "United Kingdom"]
       .groupby("Country", as_index=False)
       .agg(revenue_total=("Revenue","sum"), unidades=("Quantity","sum"),
            num_clientes=("CustomerID","nunique"))
       .sort_values("revenue_total", ascending=False)
       .head(5))
guardar(p6, "06_top5_paises", "p6_top5_paises",
        f"País #1 fuera de UK: {p6.iloc[0]['Country']}")

# ── P7: Ticket promedio ──────────────────────────────────────
ticket = v.groupby("InvoiceNo")["Revenue"].sum()
guardar(
    pd.DataFrame({
        "ticket_promedio": [round(ticket.mean(), 2)],
        "ticket_minimo":   [round(ticket.min(), 2)],
        "ticket_maximo":   [round(ticket.max(), 2)],
    }),
    "07_ticket_promedio", "p7_ticket_promedio",
    f"Ticket promedio por factura: £{ticket.mean():,.2f}"
)

# ── P8: Productos por factura ────────────────────────────────
items = v.groupby("InvoiceNo")["StockCode"].count()
guardar(
    pd.DataFrame({
        "minimo":   [int(items.min())],
        "maximo":   [int(items.max())],
        "promedio": [round(items.mean(), 2)],
    }),
    "08_productos_por_factura", "p8_productos_por_factura",
    "Min/Max/Avg de líneas de producto por factura"
)

# ── P9: Mes con más ventas ───────────────────────────────────
p9 = (v.groupby(["Month","MonthName"], as_index=False)
       .agg(revenue_total=("Revenue","sum"), unidades=("Quantity","sum"),
            num_facturas=("InvoiceNo","nunique"))
       .sort_values("revenue_total", ascending=False))
guardar(p9, "09_ventas_por_mes", "p9_ventas_por_mes",
        f"Mes top: {p9.iloc[0]['MonthName']} con £{p9.iloc[0]['revenue_total']:,.2f}")

# ── P10: % devoluciones ──────────────────────────────────────
fact_dev = int(d["InvoiceNo"].nunique())
pct      = round(fact_dev / total_fact * 100, 2)
guardar(
    pd.DataFrame({
        "total_facturas": [total_fact],
        "con_devolucion": [fact_dev],
        "porcentaje_pct": [pct],
    }),
    "10_devoluciones", "p10_devoluciones",
    f"{pct}% de las facturas tienen al menos una devolución"
)

# ── JOIN: perfil cliente ─────────────────────────────────────
compras_pd = (v.groupby(["CustomerID","Country"], as_index=False)
               .agg(total_compras=("Revenue","sum"),
                    facturas_compra=("InvoiceNo","nunique"),
                    unidades=("Quantity","sum"))
               .round({"total_compras": 2}))
devols_pd  = (d.groupby("CustomerID", as_index=False)
               .agg(total_devoluciones=("Revenue","sum"),
                    facturas_devolucion=("InvoiceNo","nunique"))
               .round({"total_devoluciones": 2}))
perfil_pd  = (compras_pd.merge(devols_pd, on="CustomerID", how="left")
                        .fillna({"total_devoluciones": 0.0, "facturas_devolucion": 0}))
perfil_pd["balance_neto"] = (perfil_pd["total_compras"] + perfil_pd["total_devoluciones"]).round(2)
perfil_pd  = perfil_pd.sort_values("balance_neto", ascending=False)
guardar(perfil_pd, "11_join_perfil_cliente", "join_perfil_cliente",
        "JOIN compras + devoluciones → balance neto por cliente")

# ── WINDOW: ranking top 3 por país ───────────────────────────
base_rank = (v.groupby(["CustomerID","Country"], as_index=False)
              .agg(total_gastado=("Revenue","sum"),
                   num_facturas=("InvoiceNo","nunique"))
              .round({"total_gastado": 2}))
base_rank["rank_en_pais"] = (base_rank.groupby("Country")["total_gastado"]
                                      .rank(method="min", ascending=False).astype(int))
ranking_pd = (base_rank[base_rank["rank_en_pais"] <= 3]
              .sort_values(["Country","rank_en_pais"]))
guardar(ranking_pd, "12_window_ranking_pais", "window_ranking_pais",
        "Top 3 clientes por revenue dentro de cada país")

# ── Resumen ejecutivo ─────────────────────────────────────────
resumen_pd = pd.DataFrame({
    "total_facturas":   [total_fact],
    "clientes_unicos":  [total_cli],
    "ingreso_total":    [round(v["Revenue"].sum(), 2)],
    "ticket_promedio":  [round(ticket.mean(), 2)],
    "pct_devoluciones": [pct],
    "producto_top":     [p4.iloc[0]["Description"]],
    "cliente_top_id":   [p5.iloc[0]["CustomerID"]],
    "pais_top_externo": [p6.iloc[0]["Country"]],
    "mes_top":          [p9.iloc[0]["MonthName"]],
})
guardar(resumen_pd, "00_resumen_general", "resumen_general",
        "KPIs ejecutivos del dataset completo")

conn.close()

# ============================================================
# 5. VERIFICAR TABLAS EN SQLITE
# ============================================================
print("\n📋 Tablas creadas en SQLite:")
conn2 = sqlite3.connect(DB_PATH)
tablas = pd.read_sql("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name", conn2)
for t in tablas["name"]:
    n = pd.read_sql(f"SELECT COUNT(*) as filas FROM [{t}]", conn2).iloc[0,0]
    print(f"   📁 {t:<35} {n:>6} fila(s)")
conn2.close()

# ============================================================
# 6. SPARK — lee desde SQLite vía CSV (JVM puro, no crashea)
# ============================================================
print("\n🔥 Iniciando PySpark para mostrar tablas...\n")

spark = (SparkSession.builder
    .appName("Taller1_OnlineRetail")
    .master("local[1]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

def leer(nombre_csv):
    return spark.read.csv(
        f"resultados/{nombre_csv}.csv",
        header=True, inferSchema=True
    )

print("📊 TABLA 1 — Resumen General:")
leer("00_resumen_general").show(truncate=False)

print("📊 TABLA 2 — Top 10 Productos:")
leer("04_productos_mas_vendidos").limit(10).show(truncate=False)

print("📊 TABLA 3 — Top 10 Clientes:")
leer("05_clientes_mayor_compra").limit(10).show(truncate=False)

print("📊 TABLA 4 — Ventas por Mes:")
leer("09_ventas_por_mes").show(12, truncate=False)

print("📊 TABLA 5 — JOIN: Perfil del Cliente (Top 15):")
leer("11_join_perfil_cliente").limit(15).show(truncate=False)

print("📊 TABLA 6 — WINDOW: Top 3 Clientes por País:")
leer("12_window_ranking_pais").show(45, truncate=False)

spark.stop()

# ============================================================
# 7. RESUMEN FINAL
# ============================================================
print("\n" + "="*55)
print("  RESUMEN EJECUTIVO")
print("="*55)
print(f"  P1  Total facturas:      {total_fact:,}")
print(f"  P2  Clientes únicos:     {total_cli:,}")
print(f"  P3  Ingreso total:       £{v['Revenue'].sum():,.2f}")
print(f"  P4  Producto top:        {p4.iloc[0]['Description']}")
print(f"  P5  Cliente top (ID):    {p5.iloc[0]['CustomerID']}")
print(f"  P6  País #1 fuera UK:    {p6.iloc[0]['Country']}")
print(f"  P7  Ticket promedio:     £{ticket.mean():,.2f}")
print(f"  P9  Mes top:             {p9.iloc[0]['MonthName']}")
print(f"  P10 % devoluciones:      {pct}%")
print("="*55)
print(f"\n✅ Base de datos: resultados/online_retail.db")
print(f"✅ CSVs:          resultados/*.csv")