# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

import sys
import os

print(os.getcwd())
project_pth = os.path.join(os.getcwd(),'..','..')

sys.path.append(project_pth)

from utils.transformations import reusable

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dim User

# COMMAND ----------

df = spark.read.format("parquet")\
    .load("abfss://bronze@storagespotifypro.dfs.core.windows.net/DimUser")

# COMMAND ----------

display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### AUTOLOADER

# COMMAND ----------

df_user = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format", "parquet")\
    .option("cloudFiles.schemaLocation", "abfss://silver@storagespotifypro.dfs.core.windows.net/DimUser/checkpoint")\
        .option("schemaEvolutionMode", "addNewColumns")\
    .load("abfss://bronze@storagespotifypro.dfs.core.windows.net/DimUser")


# COMMAND ----------

import uuid
display(df_user, 
        checkpointLocation = f"abfss://silver@storagespotifypro.dfs.core.windows.net/DimUser/display_checkpoint/{uuid.uuid4()}",
        outputMode = "append")

# COMMAND ----------

import uuid
df_user = df_user.withColumn("user_name", upper(col("user_name")))
display(df_user, checkpointLocation = f"abfss://silver@storagespotifypro.dfs.core.windows.net/DimUser/display_checkpoint/{uuid.uuid4()}", outputMode = "append")

# COMMAND ----------

df_user.columns

# COMMAND ----------

df_user_obj = reusable()


df_user = df_user_obj.dropColumns(df_user, ['_rescued_data'])
df_user = df_user.dropDuplicates(['user_id'])
display(df_user.columns)

# COMMAND ----------

df_user.writeStream.format('delta')\
    .outputMode("append")\
        .option("checkpointLocation", "abfss://silver@storagespotifypro.dfs.core.windows.net/DimUser/checkpoint")\
            .trigger(once = True)\
                .option("path","abfss://silver@storagespotifypro.dfs.core.windows.net/DimUser/data")\
                    .toTable("spotify_catalog.silver.dimUser")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ###Dim Artist

# COMMAND ----------

df_artist = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format", "parquet")\
    .option("cloudFiles.schemaLocation", "abfss://silver@storagespotifypro.dfs.core.windows.net/DimArtist/checkpoint")\
        .option("schemaEvolutionMode", "addNewColumns")\
    .load("abfss://bronze@storagespotifypro.dfs.core.windows.net/DimArtist")

# COMMAND ----------

import uuid
display(df_artist, 
        checkpointLocation = f"abfss://silver@storagespotifypro.dfs.core.windows.net/DimArtist/display_checkpoint/{uuid.uuid4()}",
        outputMode = "append")

# COMMAND ----------

df_art_obj = reusable()

df_artist = df_art_obj.dropColumns(df_artist, ['_rescued_data'])
df_artist = df_artist.dropDuplicates(['artist_id'])
display(df_artist.columns)

# COMMAND ----------

df_artist.writeStream.format('delta')\
    .outputMode("append")\
        .option("checkpointLocation", "abfss://silver@storagespotifypro.dfs.core.windows.net/DimArtist/checkpoint")\
            .trigger(once = True)\
                .option("path", "abfss://silver@storagespotifypro.dfs.core.windows.net/DimArtist/data")\
                    .toTable("spotify_catalog.silver.dimArtist")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Dim Track

# COMMAND ----------

df_track = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format", "parquet")\
    .option("cloudFiles.schemaLocation", "abfss://silver@storagespotifypro.dfs.core.windows.net/DimTrack/checkpoint")\
        .option("schemaEvolutionMode", "addNewColumns")\
    .load("abfss://bronze@storagespotifypro.dfs.core.windows.net/DimTrack")

# COMMAND ----------

df_track = df_track.withColumn("durationFlag", when(col("duration_sec") < 150, "low")\
                                                .when(col("duration_sec") < 300, "medium")\
                                                    .otherwise("high"))

df_track = df_track.withColumn("track_name", regexp_replace(col("track_name"), '-',' '))

df_track = reusable().dropColumns(df_track, ['_rescued_date'])
df_track = df_track.dropDuplicates(['track_id'])

# COMMAND ----------

df_track.writeStream.format('delta')\
    .outputMode("append")\
        .option("checkpointLocation", "abfss://silver@storagespotifypro.dfs.core.windows.net/DimTrack/checkpoint")\
            .trigger(once = True)\
                .option("path", "abfss://silver@storagespotifypro.dfs.core.windows.net/DimTrack/data")\
                    .toTable("spotify_catalog.silver.DimTrack")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ###Dim Date

# COMMAND ----------

df_date= spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format", "parquet")\
    .option("cloudFiles.schemaLocation", "abfss://silver@storagespotifypro.dfs.core.windows.net/DimDate/checkpoint")\
        .option("schemaEvolutionMode", "addNewColumns")\
    .load("abfss://bronze@storagespotifypro.dfs.core.windows.net/DimDate")

# COMMAND ----------

df_date = reusable().dropColumns(df_date, ['_rescued_data'])

# COMMAND ----------

df_date.writeStream.format('delta')\
    .outputMode("append")\
        .option("checkpointLocation", "abfss://silver@storagespotifypro.dfs.core.windows.net/DimDate/checkpoint")\
            .trigger(once = True)\
                .option("path", "abfss://silver@storagespotifypro.dfs.core.windows.net/DimDate/data")\
                    .toTable("spotify_catalog.silver.DimDate")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ###Fact Stream

# COMMAND ----------

df_fact_stream= spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format", "parquet")\
    .option("cloudFiles.schemaLocation", "abfss://silver@storagespotifypro.dfs.core.windows.net/FactStream/checkpoint")\
        .option("schemaEvolutionMode", "addNewColumns")\
    .load("abfss://bronze@storagespotifypro.dfs.core.windows.net/FactStream")

# COMMAND ----------

df_fact_stream = reusable().dropColumns(df_fact_stream, ['_rescued_data'])
df_fact_stream.writeStream.format('delta')\
    .outputMode("append")\
        .option("checkpointLocation", "abfss://silver@storagespotifypro.dfs.core.windows.net/FactStream/checkpoint")\
            .trigger(once = True)\
                .option("path", "abfss://silver@storagespotifypro.dfs.core.windows.net/FactStream/data")\
                    .toTable("spotify_catalog.silver.FactStream")

# COMMAND ----------

# Check data of all silver tables
tables = [
    "spotify_catalog.silver.dimUser",
    "spotify_catalog.silver.dimArtist",
    "spotify_catalog.silver.DimTrack",
    "spotify_catalog.silver.DimDate",
    "spotify_catalog.silver.FactStream"
]

for table in tables:
    print(f"\n{'='*60}")
    print(f"Table: {table}")
    print(f"{'='*60}")
    df = spark.read.table(table)
    print(f"Row Count: {df.count()}")
    print(f"Columns: {df.columns}")
    df.show(5, truncate=False)

# COMMAND ----------

