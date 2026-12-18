# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Run only after all 8 part scripts have completed successfully.
# This uses a local temporary file to assemble parts, avoiding append on Volumes.
# Requires READ VOLUME and WRITE VOLUME permissions.
import os
import hashlib
import shutil
import tempfile

DEST_DIR = "/Volumes/taxicatalog_sdp/bronze/raw/YellowTaxis"
DEST = DEST_DIR + "/YellowTaxis_202601.csv"
PARTS = [DEST_DIR + f"/YellowTaxis_202601.part{i:02d}" for i in range(1, 9)]
EXPECTED_SIZE = 123542360
EXPECTED_SHA256 = "6dcb42dec47379ec10c5857ac7c2c210a44d4f98841926a3e1bccc46e9b32981"
EXPECTED_PART_SHA256 = ['d681f7232471167b064fe1f476255422ffd4e8ff39eaf4ab37be4deb1e4c338a', '240d24476958e8781c2d32d3adc44cc89b79138c0ae316cdfb112b22d67b42f6', '5519cd629964b522b22398a76461ddaf78091ad0568a2833a3246485461f5ed2', '700bf35faccc64ea4c883b0f983a2b9e99fb9ef782171273da8a1e7340c36d23', '9b75992fb089805fa9e0aceefc94de1bc9a4e978d3f2c9c41945dcb7fcfd52fb', '38f774f5c8115c9b3a3a08f522d95b1c0c4995f789fb31d8cbd0a379d45f70b5', '36bf82eb37ba031d3369d109e9dc6ee2a354846ab84d3ffa8b4640606c716284', '6845792d7943349c092279c6bcc8db892aa30921efaca24621d62761c6e4c891']

for index, part_path in enumerate(PARTS):
    if not os.path.isfile(part_path):
        raise FileNotFoundError(f"Missing {part_path}. Run its Part notebook first.")
    digest = hashlib.sha256()
    with open(part_path, "rb") as part_file:
        for block in iter(lambda: part_file.read(1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != EXPECTED_PART_SHA256[index]:
        raise ValueError(f"Checksum mismatch in {part_path}. Rerun its Part notebook.")

# Local disk is used only for assembly. The final CSV is saved in the Volume.
with tempfile.TemporaryDirectory(prefix="yellow_taxis_") as temp_dir:
    local_path = os.path.join(temp_dir, "YellowTaxis_202601.csv")
    with open(local_path, "wb") as assembled:
        for part_path in PARTS:
            with open(part_path, "rb") as part_file:
                shutil.copyfileobj(part_file, assembled, length=1024 * 1024)
    if os.path.getsize(local_path) != EXPECTED_SIZE:
        raise ValueError("Final size mismatch; no output was overwritten")
    digest = hashlib.sha256()
    with open(local_path, "rb") as assembled:
        for block in iter(lambda: assembled.read(1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != EXPECTED_SHA256:
        raise ValueError("Final checksum mismatch; no output was overwritten")
    # Overwrite once; do NOT use append mode on a Unity Catalog Volume.
    with open(local_path, "rb") as assembled, open(DEST, "wb") as output:
        shutil.copyfileobj(assembled, output, length=1024 * 1024)

# Verify the completed file before deleting any parts.
verify = hashlib.sha256()
with open(DEST, "rb") as result:
    for block in iter(lambda: result.read(1024 * 1024), b""):
        verify.update(block)
assert verify.hexdigest() == EXPECTED_SHA256, "Destination verification failed; keep part files"
print(f"SUCCESS: {DEST} ({EXPECTED_SIZE:,} bytes), SHA-256 verified")
print("Part files were retained for safety. Remove them after confirming the CSV is readable.")

# COMMAND ----------

# Verify records using Spark:
# df = spark.read.option("header", True).csv(DEST)
# print("Total records:", df.count())
# display(df.limit(10))
