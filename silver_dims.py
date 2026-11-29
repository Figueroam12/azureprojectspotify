# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC ###Dim user
# MAGIC
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
import os
import sys

project_pth = os.path.join(os.getcwd(),'..','..')

sys.path.append(project_pth)

from utils.Transformations import reusable


# COMMAND ----------

df = spark.read.format("parquet").load("abfss://bronze-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimUser")

# COMMAND ----------

display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### AUTOLOADER
# MAGIC

# COMMAND ----------

df_user = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimUser/checkpoint")\
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")\
    .load("abfss://bronze-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimUser")


# COMMAND ----------

df_user= df.withColumn("user_name", upper(col("user_name")))
display(df_user)

# COMMAND ----------

df_user.printSchema()

# COMMAND ----------

df_user_obj = reusable()

##df_user= df_user_obj.dropColumns(df_user, ["updated_at"])
df_user = df_user.dropDuplicates(["user_id"])
display(df_user)

# COMMAND ----------

print(df_user.isStreaming)

# COMMAND ----------

df_user.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimUser/write_checkpoint")\
    .trigger(once=True)\
    .option("path", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimUser/data")\
    .toTable("spotify_catalog.silver.DimUser")

# COMMAND ----------

# MAGIC %md
# MAGIC ###DimArtist

# COMMAND ----------

df_art = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimArtist/checkpoint")\
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")\
    .load("abfss://bronze-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimArtist")


# COMMAND ----------

display(df_art, checkpointLocation="abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimArtist/display_checkpoint")

# COMMAND ----------

df_art_obj = reusable()

df_art = df_art_obj.dropColumns(df_art, ["rescued_data"])
df_art = df_art.dropDuplicates(["artist_id"])


# COMMAND ----------

df_art.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimArtist/write_checkpoint")\
    .trigger(once=True)\
    .option("path", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimArtist/data")\
    .toTable("spotify_catalog.silver.DimArtist")

# COMMAND ----------

# MAGIC %md
# MAGIC ###DimTrack

# COMMAND ----------

df_track = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimTrack/checkpoint")\
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")\
    .load("abfss://bronze-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimTrack")

df_track.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimTrack/write_checkpoint")\
    .trigger(once=True)\
    .option("path", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimTrack/data")\
    .toTable("spotify_catalog.silver.DimTrack")

# COMMAND ----------

df_track = df_track.withColumn("durationFlag",when(col('duration_sec')<150,"low")\
                                              .when(col('duration_sec')<300,"medium")\
                                            .otherwise("high)")
                                              
                                              )
display(df_track, checkpointLocation="abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimTrack/display_checkpoint")

# COMMAND ----------

# MAGIC %md
# MAGIC ###DimDate

# COMMAND ----------

df_date = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimDate/checkpoint")\
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")\
    .load("abfss://bronze-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimDate")

# COMMAND ----------

df_date.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimDate/write_checkpoint")\
    .trigger(once=True)\
    .option("path", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/DimDate/data")\
    .toTable("spotify_catalog.silver.DimDate")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ##FactStream
# MAGIC

# COMMAND ----------

df_fact = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format","parquet")\
    .option("cloudFiles.schemaLocation", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/FactStream/checkpoint")\
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")\
    .load("abfss://bronze-layer@spotifyazureprojectjuan.dfs.core.windows.net/FactStream")


df_fact.writeStream.format("delta")\
    .outputMode("append")\
    .option("checkpointLocation", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/FactStream/write_checkpoint")\
    .trigger(once=True)\
    .option("path", "abfss://silver-layer@spotifyazureprojectjuan.dfs.core.windows.net/FactStream/data")\
    .toTable("spotify_catalog.silver.FactStream")

# COMMAND ----------

display(df_fact)

# COMMAND ----------

