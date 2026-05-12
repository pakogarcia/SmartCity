from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, hour, to_date, date_format, when
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

INFLUX_URL    = "http://influxdb-oiem:8086"
INFLUX_TOKEN  = "mi-token-smartcity-oiem-2026"
INFLUX_ORG    = "smartcity"
INFLUX_BUCKET = "smartcity"

def escribir_en_influxdb(batch_df, batch_id):
    filas = batch_df.collect()
    if not filas:
        return
    client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
    write_api = client.write_api(write_options=SYNCHRONOUS)
    puntos = []
    for fila in filas:
        try:
            if fila.valor is None or str(fila.valor) in ("-9999.99", "ERROR_RANGO"):
                continue
            p = (Point("sensor_data")
                 .tag("id_sensor",    fila.id_sensor)
                 .tag("id_espacio",   fila.id_espacio)
                 .tag("servicio",     fila.servicio)
                 .tag("tipo_sensor",  fila.tipo_sensor)
                 .tag("categoria_bi", fila.categoria_bi)
                 .tag("unidad",       fila.unidad)
                 .field("valor",      float(fila.valor))
                 .field("coste_estimado_euros", float(fila.coste_estimado_euros) if fila.coste_estimado_euros else 0.0))
            puntos.append(p)
        except Exception as e:
            print(f"Error procesando fila: {e}")
    if puntos:
        write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=puntos)
        print(f"Batch {batch_id}: {len(puntos)} puntos escritos en InfluxDB ✓")
    client.close()

spark = SparkSession.builder \
    .appName("OIEM_Procesamiento_Streaming") \
    .master("spark://spark-master-oiem:7077") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

esquema_json = StructType([
    StructField("timestamp",     StringType(), True),
    StructField("id_sensor",     StringType(), True),
    StructField("id_espacio",    StringType(), True),
    StructField("servicio",      StringType(), True),
    StructField("tipo_sensor",   StringType(), True),
    StructField("valor",         DoubleType(), True),
    StructField("unidad",        StringType(), True),
    StructField("categoria_bi",  StringType(), True),
    StructField("costo_kwh",     DoubleType(), True),
    StructField("temp_exterior", DoubleType(), True),
    StructField("clima_lluvia",  DoubleType(), True)
])

df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka-broker-1-oiem:9092") \
    .option("subscribe", "telemetria-limpia") \
    .option("startingOffsets", "latest") \
    .load()

df_parseado = df_kafka \
    .selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), esquema_json).alias("datos")) \
    .select("datos.*")

df_transformado = df_parseado \
    .withColumn("fecha",        to_date(col("timestamp"))) \
    .withColumn("hora_del_dia", hour(col("timestamp"))) \
    .withColumn("dia_semana",   date_format(col("timestamp"), "EEEE")) \
    .withColumn("coste_estimado_euros",
                when(col("unidad") == "kWh", col("valor") * col("costo_kwh")).otherwise(0.0)) \
    .withColumn("alerta_temperatura",
                when((col("tipo_sensor").like("%Temperatura%")) & (col("valor") > 28.0), "ALERTA_CALOR")
                .when((col("tipo_sensor").like("%Temperatura%")) & (col("valor") < 17.0), "ALERTA_FRIO")
                .otherwise("NORMAL"))

query_consola = df_transformado \
    .writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .option("checkpointLocation", "/tmp/checkpoint_consola") \
    .start()

query_influx = df_transformado \
    .writeStream \
    .outputMode("append") \
    .foreachBatch(escribir_en_influxdb) \
    .trigger(processingTime="10 seconds") \
    .option("checkpointLocation", "/tmp/checkpoint_influx") \
    .start()

query_hdfs = df_transformado \
    .writeStream \
    .outputMode("append") \
    .format("parquet") \
    .partitionBy("fecha") \
    .trigger(processingTime="15 seconds") \
    .option("path", "hdfs://namenode-oiem:9000/datalake/silver/telemetria") \
    .option("checkpointLocation", "hdfs://namenode-oiem:9000/checkpoints/telemetria") \
    .start()

spark.streams.awaitAnyTermination()