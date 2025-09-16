from pyspark.sql.functions import to_json, struct
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_json, struct, window, current_timestamp, lit
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType
from pyspark.sql.functions import expr
from configs import kafka_config
from pyspark.sql.functions import regexp_replace, substring
from pyspark.sql.functions import regexp_replace, substring, to_timestamp
import os

# 0) Spark
import os
os.environ["PYSPARK_SUBMIT_ARGS"] = (
    "--packages "
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0,"
    "org.apache.spark:spark-streaming-kafka-0-10_2.13:4.0.0 "
    "pyspark-shell"
)

# Створення SparkSession
spark = (SparkSession.builder
         .appName("KafkaStreaming")
         .master("local[*]")
         .getOrCreate())

# 1) Схема вхідного JSON
payload_schema = StructType([
    StructField("sensor_id",   StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidity",    DoubleType(), True),
    StructField("timestamp",   StringType(), True),
])

# 2) Читання Kafka + парс JSON + timestamp
bootstrap = ",".join(kafka_config["bootstrap_servers"])
sec_proto = kafka_config["security_protocol"]
sasl_mech = kafka_config["sasl_mechanism"]
username = kafka_config["username"]
password = kafka_config["password"]
jaas = (
    f'org.apache.kafka.common.security.plain.PlainLoginModule '
    f'required username="{username}" password="{password}";'
)

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", bootstrap)
       .option("kafka.security.protocol", sec_proto)
       .option("kafka.sasl.mechanism", sasl_mech)
       .option("kafka.sasl.jaas.config", jaas)
       .option("subscribe", "building_sensors")
       .option("startingOffsets", "latest")
       .load())


events = (raw
          .select(from_json(col("value").cast("string"), payload_schema).alias("j"))
          .select(
              col("j.sensor_id").alias("sensor_id"),
              col("j.temperature").alias("temperature"),
              col("j.humidity").alias("humidity"),
              substring(regexp_replace(col("j.timestamp"),
                                       "T", " "), 1, 19).alias("to_ts")
          )
          .withColumn("event_time", to_timestamp(col("to_ts"), "yyyy-MM-dd HH:mm:ss"))
          .drop("to_ts")
          .withWatermark("event_time", "10 seconds")
          )

# 3) Віконна агрегація (1m, slide 30s)
agg = (events
       .groupBy(window(col("event_time"), "1 minute", "30 seconds"))
       .agg({"temperature": "avg", "humidity": "avg"})
       .withColumnRenamed("avg(temperature)", "t_avg")
       .withColumnRenamed("avg(humidity)", "h_avg")
       )

agg_flat = (agg.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("t_avg"), col("h_avg")
))

# 4) Правила з CSV
rules_schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("humidity_min", DoubleType(), True),
    StructField("humidity_max", DoubleType(), True),
    StructField("temperature_min", DoubleType(), True),
    StructField("temperature_max", DoubleType(), True),
    StructField("code", StringType(), True),
    StructField("message", StringType(), True),
])


rules_raw = (spark.read
             .option("header", True)
             .option("sep", ",")
             .schema(rules_schema)
             .csv("alerts_conditions.csv")
             )

rules_raw = rules_raw.toDF(*[c.strip() for c in rules_raw.columns])

print("RULES COLUMNS:", rules_raw.columns)

rules = (rules_raw.select(
    col("id").alias("rule_id"),
    col("humidity_min").alias("h_min"),
    col("humidity_max").alias("h_max"),
    col("temperature_min").alias("t_min"),
    col("temperature_max").alias("t_max"),
    col("code").cast("string").alias("code"),
    col("message").cast("string").alias("message"),
))

# 5) Cross-join + фільтр
joined = agg_flat.crossJoin(rules)

condition = expr("""
    (t_min != -999 AND t_avg < t_min) OR
    (t_max != -999 AND t_avg > t_max) OR
    (h_min != -999 AND h_avg < h_min) OR
    (h_max != -999 AND h_avg > h_max)
""")

alerts = (joined.where(condition)
          .select(
    col("window_start"), col("window_end"),
    col("t_avg"), col("h_avg"),
    col("rule_id"), col("code"), col("message"),
    current_timestamp().alias("alert_time")
)
)

payload = (alerts
           .select(
               struct(
                   col("window_start").alias("start"),
                   col("window_end").alias("end")
               ).alias("window"),
               col("t_avg"),
               col("h_avg"),
               col("code").cast("string").alias("code"),
               col("message").cast("string").alias("message"),
               col("alert_time").alias("timestamp")
           )
           )
alerts_json = (payload.select(to_json(struct(
    *payload.columns)).alias("value")).selectExpr("CAST(value AS STRING) AS value"))

CHK_BASE = r"C:/Projects_goit/dataEngenering/hw4/chk"
CHK_CONSOLE = f"{CHK_BASE}/alerts_console"
CHK_KAFKA = f"{CHK_BASE}/alerts_out"

q_kafka = (alerts_json.writeStream
           .format("kafka")
           .outputMode("append")
           .option("kafka.bootstrap.servers", bootstrap)
           .option("kafka.security.protocol", sec_proto)
           .option("kafka.sasl.mechanism", sasl_mech)
           .option("kafka.sasl.jaas.config", jaas)
           .option("topic", "alerts_out")
           .option("checkpointLocation", CHK_KAFKA)
           .start()
           )


q_console = (alerts.writeStream
             .outputMode("append")
             .format("console")
             .option("truncate", "false")
             .option("checkpointLocation", CHK_CONSOLE)
             .start())

# підготовка kafka опцій з configs.py
bootstrap = ",".join(kafka_config["bootstrap_servers"])
sec_proto = kafka_config["security_protocol"]
sasl_mech = kafka_config["sasl_mechanism"]
username = kafka_config["username"]
password = kafka_config["password"]
jaas = f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{username}" password="{password}";'


spark.streams.awaitAnyTermination()
