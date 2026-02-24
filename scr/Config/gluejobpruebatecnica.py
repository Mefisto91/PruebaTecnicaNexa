
# ====================== LIBRERIAS ======================
import sys
import json
import yaml
import boto3
import time
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, month
from awsglue.utils import getResolvedOptions

# ====================== INIT ======================
args = getResolvedOptions(sys.argv, ["JOB_NAME", "config_key"])
spark = SparkSession.builder.getOrCreate()
s3 = boto3.client("s3")
OPS_BUCKET = "s3bucketpruebatecnica"

start_time = time.time()

# ====================== FUNCIONES ======================
def read_yaml(bucket, key):
    obj = s3.get_object(Bucket=bucket, Key=key)
    return yaml.safe_load(obj["Body"].read())

def read_checkpoint(bucket, key):
    try:
        obj = s3.get_object(Bucket=bucket, Key=key)
        return json.loads(obj["Body"].read())["last_file"]
    except:
        return None

def write_checkpoint(bucket, key, last_file):
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps({"last_file": last_file})
    )

def list_files(bucket, prefix, extension):
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
    return sorted([
        obj["Key"]
        for obj in resp.get("Contents", [])
        if obj["Key"].endswith(extension)
    ])

def log_metric(dataset, payload):
    s3.put_object(
        Bucket=OPS_BUCKET,
        Key=f"ops/logs/{dataset}.json",
        Body=json.dumps(payload, indent=2)
    )


config = read_yaml(OPS_BUCKET, f"ops/config/{args['config_key']}")

dataset = config["dataset"]
source = config["source"]
target = config["target"]
mapping = config.get("mapping", {})
quality = config.get("quality", {})
checkpoint_key = config.get("incremental", {}).get("checkpoint")


# ====================== ARCHIVOS INCREMENTALES ======================
last_file = read_checkpoint(OPS_BUCKET, checkpoint_key) if checkpoint_key else None
ext = ".parquet" if source["format"] == "parquet" else ".csv"
files = list_files(source["bucket"], source["prefix"], ext)
if last_file:
    files = [f for f in files if f > last_file]

try: # tu código aquí 
    if not files: print("No hay archivos para procesar") 
    sys.exit(0) 
except SystemExit as e: 
    print(f"Glue Job terminado: {e}")


df = spark.read.format(source["format"]).load(
    [f"s3://{source['bucket']}/{f}" for f in files]
)

rows_read = df.count()


for logical, physical in mapping.items():
    if physical in df.columns:
        df = df.withColumnRenamed(physical, logical)


if "pickup_datetime" in df.columns:
    df = df.withColumn("year", year("pickup_datetime")) \
           .withColumn("month", month("pickup_datetime"))


invalid_df = None
failed_rules = []

def quarantine(filter_condition, rule_name):
    global invalid_df
    failed_rules.append(rule_name)
    bad = df.filter(filter_condition)
    if invalid_df is None:
        invalid_df = bad
    else:
        invalid_df = invalid_df.union(bad)
    return df.filter(~filter_condition)

# ====================== REGLAS CALIDAD DE DATOS ======================
for c in quality.get("not_null", []):
    if c in df.columns:
        df = quarantine(col(c).isNull(), f"not_null_{c}")

for c, min_val in quality.get("min_value", {}).items():
    if c in df.columns:
        df = quarantine(col(c) < min_val, f"min_value_{c}")

for c, (min_val, max_val) in quality.get("range", {}).items():
    if c in df.columns:
        df = quarantine((col(c) < min_val) | (col(c) > max_val), f"range_{c}")

rows_valid = df.count()
rows_invalid = rows_read - rows_valid

if invalid_df and rows_invalid > 0:
    invalid_df.write.mode("append").parquet(
        f"s3://{OPS_BUCKET}/ops/quarantine/{dataset}/"
    )

# ====================== ESCRITURA EN SILVER ======================
df.write \
  .mode("append") \
  .partitionBy(target["partition_by"]) \
  .option("compression", "snappy") \
  .parquet(f"s3://{target['bucket']}/{target['prefix']}")


# ====================== EVITA DUPLICIDAD ======================
if checkpoint_key:
    write_checkpoint(OPS_BUCKET, checkpoint_key, max(files))

duration_sec = time.time() - start_time
log_metric(dataset, {
    "dataset": dataset,
    "files_processed": len(files),
    "rows_read": rows_read,
    "rows_valid": rows_valid,
    "rows_invalid": rows_invalid,
    "failed_rules": failed_rules,
    "job_duration_sec": duration_sec,
    "invalid_percentage": rows_invalid / rows_read * 100
})

