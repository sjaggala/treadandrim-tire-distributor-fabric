# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "3ffce766-709f-447c-b37a-2429ca9fd263",
# META       "default_lakehouse_name": "lh_treadandrim",
# META       "default_lakehouse_workspace_id": "0d5f9832-b12c-4f01-b0bc-bb24a72eb427",
# META       "known_lakehouses": [
# META         {
# META           "id": "3ffce766-709f-447c-b37a-2429ca9fd263"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# config

import re
from datetime import datetime, timezone
from pyspark.sql import functions as F

RAW_ROOT      = "Files/bronze/raw"
BRONZE_PREFIX = "bronze"

batch_id = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
load_ts  = datetime.now(timezone.utc).isoformat()
print("batch_id =", batch_id, "| load_ts =", load_ts)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def list_csvs(root):
    found = []
    for entry in notebookutils.fs.ls(root):
        if entry.isDir:
            for f in notebookutils.fs.ls(entry.path):
                if f.name.lower().endswith(".csv"):
                    found.append(f.path)
        elif entry.name.lower().endswith(".csv"):
            found.append(entry.path)
    return sorted(found)

csv_files = list_csvs(RAW_ROOT)
print(f"found {len(csv_files)} csv files:")
for p in csv_files:
    print("  ", p)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#helpers

def table_name_for(path):
    parts  = path.rstrip("/").split("/")
    entity = re.sub(r"\.csv$", "", parts[-1], flags=re.I)
    source = parts[-2].lstrip("_") if len(parts) >= 2 else "misc"
    name   = f"{BRONZE_PREFIX}_{source}_{entity}".lower()
    return re.sub(r"[^0-9a-z_]", "_", name).strip("_")

def load_bronze(path):
    df = (spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .csv(path))
    df = (df
          .withColumn("_source_file",    F.lit(path))
          .withColumn("_source_system",  F.lit(path.split("/")[-2]))
          .withColumn("_load_timestamp", F.lit(load_ts))
          .withColumn("_batch_id",       F.lit(batch_id)))
    tbl = table_name_for(path)
    (df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tbl))
    return tbl, df.count()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#run the load

results = []
for p in csv_files:
    tbl, n = load_bronze(p)
    results.append((tbl, n))
    print(f"{n:>9,}  {tbl}")
print(f"\nBronze load complete: {len(results)} tables, {sum(n for _, n in results):,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#quick validation

display(spark.sql("SHOW TABLES").filter("tableName like 'bronze_%'"))
display(spark.sql("SELECT * FROM bronze_wholesale_erp_dealers LIMIT 5"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
