from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import sys

# --- CONFIGURACIÓN DE RUTAS --
BUCKET = "comercio360-alexandergavilanezcastro-2026"
BASE_PATH = f"s3a://{BUCKET}/comercio360/alexandergavilanezcastro"
PATH_RAW = f"{BASE_PATH}/raw"
PATH_RESULTS = f"{BASE_PATH}/resultados/consulta_a"

# 1. Crear la sesión de Spark
spark = SparkSession.builder \
    .appName("Comercio360 - Consulta A - Top Productos") \
    .getOrCreate()

# --- CONFIGURACIÓN DE CREDENCIALES  ---
sc = spark.sparkContext
hadoop_conf = sc._jsc.hadoopConfiguration()
hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")


# 2. Carga de datos desde S3
print(f"Leyendo datos desde: {PATH_RAW}...")
df_orders = spark.read.csv(f"{PATH_RAW}/orders.csv", header=True, inferSchema=True)
df_items = spark.read.csv(f"{PATH_RAW}/order_items.csv", header=True, inferSchema=True)
df_products = spark.read.csv(f"{PATH_RAW}/products.csv", header=True, inferSchema=True)

# 3. Transformaciones (Consulta A: Top productos por facturación diaria)
# Unimos pedidos con sus líneas de detalle
df_ventas = df_items.join(df_orders, "order_id") \
                    .join(df_products, "product_id")

# Calculamos el importe por cada línea (cantidad * precio unitario)
df_ventas = df_ventas.withColumn("total_linea", F.col("quantity") * F.col("unit_price"))

# Agrupamos por día y producto para sumar la facturación
df_resumen = df_ventas.groupBy("order_date", "product_name", "category").agg(
    F.sum("total_linea").alias("facturacion_diaria")
)

# 4. Crear el Ranking (Top 10 productos más vendidos por día)
window_spec = Window.partitionBy("order_date").orderBy(F.desc("facturacion_diaria"))

df_final = df_resumen.withColumn("rank", F.rank().over(window_spec)) \
                     .filter(F.col("rank") <= 10)

# --- ANÁLISIS DEL DAG ---
print("\n--- PLAN DE EJECUCIÓN (DAG) ---")
df_final.explain(True) 

# 5. Mostrar resultados por consola 
print("\nVista previa de los resultados (Top 10 por día):")
df_final.orderBy("order_date", "rank").show(20)

# 6. Guardar resultados en S3 
print(f"Guardando resultados en: {PATH_RESULTS}...")

# Guardar en CSV 
df_final.write.mode("overwrite").option("header", "true").csv(f"{PATH_RESULTS}_csv")

# Guardar en Parquet 
df_final.write.mode("overwrite").parquet(f"{PATH_RESULTS}_parquet")

print("¡Proceso completado con éxito!")
spark.stop()
