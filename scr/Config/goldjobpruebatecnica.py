
# ====================== LIBRERIAS ======================
import sys
import yaml
import boto3
import json
import time
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sha2, concat_ws, year, month
from awsglue.utils import getResolvedOptions


# ====================== INIT ======================
args = getResolvedOptions(sys.argv, ["JOB_NAME", "config_key"])
spark = SparkSession.builder.getOrCreate()
s3 = boto3.client("s3")
OPS_BUCKET = "s3bucketpruebatecnica"
start_time = time.time()


def log_metric(dataset, payload):
    s3.put_object(
        Bucket=OPS_BUCKET,
        Key=f"ops/logs/{dataset}.json",
        Body=json.dumps(payload, indent=2)
    )


obj = s3.get_object(Bucket=OPS_BUCKET, Key=f"ops/config/{args['config_key']}")
config = yaml.safe_load(obj["Body"].read())

trips = spark.read.option("recursiveFileLookup", "true").parquet(
    f"s3://{config['sources']['trips']['bucket']}/{config['sources']['trips']['prefix']}"
)


zones = spark.read.option("header", True).csv(
    f"s3://{config['sources']['zones']['bucket']}/{config['sources']['zones']['prefix']}"
)

zones = zones.select(
    col("LocationID").cast("int"),
    col("Zone").alias("zone_name")
)

df = trips.join(zones, trips.PULocationID == zones.LocationID, "left") \
          .withColumnRenamed("zone_name", "pickup_zone") \
          .drop("LocationID")

zones_drop = zones.withColumnRenamed("zone_name", "dropoff_zone")
df = df.join(zones_drop, df.DOLocationID == zones_drop.LocationID, "left") \
       .drop("LocationID")

df = df.withColumn(
    "trip_id",
    sha2(
        concat_ws(
            "|",
            col("VendorID"),
            col("pickup_datetime").cast("string"),
            col("PULocationID"),
            col("DOLocationID")
        ),
        256
    )
)

df = df.withColumn("year", year(col("pickup_datetime"))) \
       .withColumn("month", month(col("pickup_datetime")))

checkpoint_key = config.get("incremental", {}).get("checkpoint")
last_file = None
try:
    last_file_obj = s3.get_object(Bucket=OPS_BUCKET, Key=checkpoint_key)
    last_file = json.loads(last_file_obj["Body"].read())["last_file"]
except:
    pass


try:
    gold_existing = spark.read.parquet(f"s3://{config['target']['bucket']}/{config['target']['prefix']}")
    df = gold_existing.union(df).dropDuplicates(["trip_id"])
except:
    pass 

# ====================== ESCRITURA EN GOLD ======================
df.write.mode("overwrite") \
  .partitionBy(config["target"]["partition_by"]) \
  .option("compression", "snappy") \
  .parquet(f"s3://{config['target']['bucket']}/{config['target']['prefix']}")

if checkpoint_key:
    s3.put_object(Bucket=OPS_BUCKET, Key=checkpoint_key, Body=json.dumps({"last_file": str(datetime.now())}))

duration_sec = time.time() - start_time
rows_processed = df.count()

log_metric("fact_trips", {
    "rows_written": rows_processed,
    "job_duration_sec": duration_sec
})

