from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, avg, when, round

# ==========================================
# INICIALIZAR SPARK SESSION
# ==========================================
spark = SparkSession.builder \
    .appName("OIEM_Batch_Derroche_Energetico") \
    .master("spark://spark-master-oiem:7077") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("--- Iniciando Procesamiento Batch O.I.E.M (Capa Gold) ---")

# ==========================================
# 1. LEER DATOS HISTÓRICOS (Capa Silver desde HDFS)
# ==========================================
print("1/5 Leyendo histórico de telemetría desde HDFS...")
df_silver = spark.read.parquet("hdfs://namenode-oiem:9000/datalake/silver/telemetria")

# DEBUG: mostrar qué valores únicos hay en 'unidad' para detectar desajustes
print("  [DEBUG] Valores únicos en columna 'unidad':")
df_silver.select("unidad").distinct().show(20, truncate=False)

# ==========================================
# 2. LEER METADATOS (Catálogo de Espacios)
# ==========================================
print("2/5 Leyendo metadatos de edificios...")
df_espacios_raw = spark.read \
    .option("header", "true") \
    .option("delimiter", ";") \
    .csv("file:///opt/spark/espacios_montilla.csv")

# El CSV tiene "ID_ESPACIO", "SERVICIO"… pero el Silver tiene "id_espacio", "servicio"…
df_espacios = df_espacios_raw.toDF(*[c.lower() for c in df_espacios_raw.columns])

print("  [DEBUG] Columnas de espacios tras normalizar:")
print(df_espacios.columns)
print(f"  [DEBUG] Registros en catálogo de espacios: {df_espacios.count()}")

# ==========================================
# 3. AGREGACIÓN POR ESPACIO Y FECHA
# ==========================================
print("3/5 Calculando agregaciones por edificio y día...")
df_agrupado = df_silver.groupBy("id_espacio", "fecha").agg(

    # Cubre desajustes entre lo que escribe el simulador y el valor esperado
    round(sum(
        when(
            (col("unidad") == "kWh") | (col("tipo_sensor").like("%Consumo%")),
            col("valor")
        ).otherwise(0)
    ), 2).alias("consumo_total_kwh"),

    # Presencia media: solo sensores de personas/aforo/PIR
    round(avg(
        when(col("unidad") == "Personas", col("valor")).otherwise(None)
    ), 1).alias("presencia_media"),

    # Temperatura exterior media del día
    round(avg(col("temp_exterior")), 1).alias("temp_exterior_media")
)

print(f"  [DEBUG] Registros tras agregación: {df_agrupado.count()}")

# ==========================================
# 4. JOIN con metadatos de edificios
# ==========================================
print("4/5 Cruzando datos con catálogo de edificios (JOIN)...")
df_join = df_agrupado.join(df_espacios, "id_espacio", "left")

# Mostrar cuántos registros tienen SERVICIO nulo (JOIN fallido)
nulos = df_join.filter(col("servicio").isNull()).count()
total = df_join.count()
print(f"  [DEBUG] Registros totales tras JOIN: {total} | Sin SERVICIO (JOIN fallido): {nulos}")

# ==========================================
# 5. CÁLCULO DEL KPI — Índice de Derroche Energético
# ==========================================
# Fórmula: consumo_total_kwh / (presencia_media + 1)
# +1 para evitar división por cero. Mayor valor = más derroche.
df_gold = df_join.withColumn(
    "indice_derroche",
    round(col("consumo_total_kwh") / (col("presencia_media") + 1), 2)
)

# ==========================================
# 6. MOSTRAR TOP DERROCHADORES (Para la demo)
# ==========================================
print("\n=== TOP EDIFICIOS POR DERROCHE ENERGÉTICO ===")
df_gold.select(
    "fecha", "servicio", "consumo_total_kwh",
    "presencia_media", "temp_exterior_media", "indice_derroche"
) \
    .filter(col("servicio").isNotNull()) \
    .orderBy(col("indice_derroche").desc()) \
    .show(20, truncate=False)

# ==========================================
# 7. GUARDAR EN HDFS — Capa Gold
# ==========================================
print("5/5 Guardando resultados en HDFS (Capa Gold)...")
df_gold.write \
    .mode("overwrite") \
    .parquet("hdfs://namenode-oiem:9000/datalake/gold/resumen_diario")

# ==========================================
# 8. INYECTAR EN POSTGRESQL — Capa de Servicio para Grafana
# ==========================================
print("  Inyectando datos en PostgreSQL para Grafana...")

url_postgres = "jdbc:postgresql://postgres-oiem:5432/oiem_db"
propiedades = {
    "user": "oiem_user",
    "password": "oiem_password",
    "driver": "org.postgresql.Driver"
}

# Solo escribimos los registros que tienen SERVICIO resuelto (JOIN exitoso)
df_gold.filter(col("servicio").isNotNull()) \
    .write \
    .mode("overwrite") \
    .jdbc(url=url_postgres, table="indice_derroche", properties=propiedades)

print("--- Procesamiento Batch Finalizado con Éxito ---")
spark.stop()