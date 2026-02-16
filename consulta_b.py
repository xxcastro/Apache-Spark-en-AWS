from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# --- CONFIGURACIÓN ---
BUCKET = "comercio360-alexandergavilanezcastro-2026"
BASE_PATH = f"s3a://{BUCKET}/comercio360/alexandergavilanezcastro"
PATH_RAW = f"{BASE_PATH}/raw"
PATH_RESULTS = f"{BASE_PATH}/resultados/consulta_b"

spark = SparkSession.builder.appName("Consulta B - Categorias").getOrCreate()

# 1. Carga de datos
df_items = spark.read.csv(f"{PATH_RAW}/order_items.csv", header=True, inferSchema=True)
df_products = spark.read.csv(f"{PATH_RAW}/products.csv", header=True, inferSchema=True)

# 2. Transformación: Unir con productos para obtener la categoría
df_joined = df_items.join(df_products, "product_id")

# 3. Cálculo: Facturación por categoría
# Importe = cantidad * precio
df_categorias = df_joined.withColumn("importe", F.col("quantity") * F.col("unit_price")) \
    .groupBy("category") \
    .agg(F.sum("importe").alias("facturacion_total")) \
    .orderBy(F.desc("facturacion_total"))

# 4. Mostrar y Analizar
print("\n--- RANKING DE CATEGORÍAS ---")
df_categorias.show()

print("\n--- PLAN FÍSICO (DAG) ---")
df_categorias.explain(True)

# 5. Guardar resultados
df_categorias.write.mode("overwrite").parquet(f"{PATH_RESULTS}_parquet")
df_categorias.write.mode("overwrite").csv(f"{PATH_RESULTS}_csv", header=True)

spark.stop()
