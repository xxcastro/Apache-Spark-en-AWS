from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# --- CONFIGURACIÓN ---
BUCKET = "comercio360-alexandergavilanezcastro-2026"
BASE_PATH = f"s3a://{BUCKET}/comercio360/alexandergavilanezcastro"
PATH_RAW = f"{BASE_PATH}/raw"
PATH_RESULTS = f"{BASE_PATH}/resultados/consulta_c"

spark = SparkSession.builder.appName("Consulta C - Fidelizacion").getOrCreate()

# 1. Carga de datos
df_customers = spark.read.csv(f"{PATH_RAW}/customers.csv", header=True, inferSchema=True)
df_orders = spark.read.csv(f"{PATH_RAW}/orders.csv", header=True, inferSchema=True)
df_items = spark.read.csv(f"{PATH_RAW}/order_items.csv", header=True, inferSchema=True)

# 2. Transformación: Unir tablas
df_ventas = df_items.join(df_orders, "order_id") \
                    .join(df_customers, "customer_id")

# 3. Cálculo: Gasto total por cliente 
df_ranking_clientes = df_ventas.withColumn("importe", F.col("quantity") * F.col("unit_price")) \
    .groupBy("customer_id", "email", "city") \
    .agg(F.sum("importe").alias("gasto_total")) \
    .orderBy(F.desc("gasto_total"))

# 4. Resultados
print("\n=== RANKING DE CLIENTES (TOP SPENDERS) ===")
df_ranking_clientes.show(20)

# 5. Escritura en S3
df_ranking_clientes.write.mode("overwrite").parquet(f"{PATH_RESULTS}_parquet")
df_ranking_clientes.write.mode("overwrite").option("header", "true").csv(f"{PATH_RESULTS}_csv")

print(">>> Consulta C finalizada correctamente.")
spark.stop()
