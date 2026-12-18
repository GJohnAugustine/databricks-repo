# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Recreate TaxiZones.csv in Unity Catalog Volume; requires WRITE VOLUME.
import os
import base64
import zlib
import hashlib

TARGET = "/Volumes/taxicatalog_sdp/bronze/raw/TaxiZones/TaxiZones.csv"
EXPECTED_SIZE = 12322
EXPECTED_SHA256 = "598bfdd5170dcd8b9cfb5ec7f8dc283552e1b79cf0bcf3b7a0463fec1bfef115"
PAYLOAD = (
    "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"
    "fhl7vxy//fIXjuT9Ww=="
)
content = zlib.decompress(base64.b64decode(PAYLOAD))
assert len(content) == EXPECTED_SIZE
assert hashlib.sha256(content).hexdigest() == EXPECTED_SHA256
os.makedirs(os.path.dirname(TARGET), exist_ok=True)
with open(TARGET, "wb") as file:
    file.write(content)
with open(TARGET, "rb") as file:
    assert hashlib.sha256(file.read()).hexdigest() == EXPECTED_SHA256
print(f"Created {TARGET} ({len(content):,} bytes), SHA-256 verified")

# COMMAND ----------

# df = spark.read.option("header", True).csv(TARGET)
# print("Total records:", df.count())
# display(df.limit(10))
