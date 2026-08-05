# Databricks notebook source
# MAGIC %md
# MAGIC # **DIMUSER**

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

df=spark.read.format('parquet')\
    .load('abfss://bronze@storagespotifyexon.dfs.core.windows.net/DimUser')

# COMMAND ----------

display(df)

# COMMAND ----------

df_user = (
    spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", "abfss://silver@storagespotifyexon.dfs.core.windows.net/DimUser/schema_checkpoint")
        .load("abfss://bronze@storagespotifyexon.dfs.core.windows.net/DimUser")
)


# COMMAND ----------

display(
    df_user,
    checkpointLocation="abfss://silver@storagespotifyexon.dfs.core.windows.net/DimUser/checkpoint"
)

# COMMAND ----------

df_user = df_user.withColumn('user_name', upper(col('user_name')))


# COMMAND ----------

df_user.isStreaming

# COMMAND ----------

df_user=df_user.dropDuplicates(['user_id'])


# COMMAND ----------

df_user.writeStream.format('delta')\
    .outputMode("append")\
        .option('checkpointLocation',"abfss://silver@storagespotifyexon.dfs.core.windows.net/DimUser/checkpoint_v2")\
            .trigger(once=True)\
                .option('path','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimUser/data')\
                    .toTable('spotify_cata.silver.DimUser')

# COMMAND ----------

# MAGIC %md
# MAGIC # **DIMARTIST**

# COMMAND ----------

df=spark.read.format('parquet')\
    .load('abfss://bronze@storagespotifyexon.dfs.core.windows.net/DimArtist')

display(df)

# COMMAND ----------

df_art=spark.readStream.format("cloudfiles")\
    .option('cloudfiles.format','parquet')\
        .option('cloudFiles.schemaLocation','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimArtist/checkpoint').option('checkpointLocation','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimArtist/checkpoint')\
            .load('abfss://bronze@storagespotifyexon.dfs.core.windows.net/DimArtist')
display(df_art, checkpointLocation='abfss://silver@storagespotifyexon.dfs.core.windows.net/DimArtist/checkpoint')



# COMMAND ----------

df_art=df_art.dropDuplicates(['artist_id'])

# COMMAND ----------

df_art.writeStream.format('delta')\
    .outputMode("append")\
        .option('checkpointLocation','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimArtist/checkpoint_v2')\
            .trigger(once=True)\
                .option('path','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimArtist/data')\
                    .toTable('spotify_cata.silver.DimArtist')

# COMMAND ----------

# MAGIC %md
# MAGIC # **DimTrack**

# COMMAND ----------

df=spark.read.format('parquet')\
    .load('abfss://bronze@storagespotifyexon.dfs.core.windows.net/DimArtist')
display(df)

# COMMAND ----------

df_track=spark.readStream.format("cloudfiles")\
    .option('cloudfiles.format','parquet')\
        .option('cloudFiles.schemaLocation','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimTrack/checkpoint').option('checkpointLocation','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimTrack/checkpoint')\
            .load('abfss://bronze@storagespotifyexon.dfs.core.windows.net/DimTrack')


# COMMAND ----------

df_track=df_track.dropDuplicates(["artist_id"])

# COMMAND ----------

df_track=df_track.withColumn(
    'duration_flag',
    when(col("duration_sec")<150,'low')
    .when(col("duration_sec")<300,'medium')
    .otherwise('high')
    )
    

# COMMAND ----------

df_track = df_track.withColumn(
    'trackname', 
     regexp_replace(col("track_name"),'-'," ")
)

# COMMAND ----------

df_track.writeStream.format('delta')\
    .outputMode("append")\
        .option('checkpointLocation','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimTrack/checkpoint_v2')\
            .trigger(once=True)\
                .option('path','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimTrack/data')\
                    .toTable('spotify_cata.silver.DimTrack')

# COMMAND ----------

# MAGIC %md
# MAGIC # **DimDate**

# COMMAND ----------

df=spark.read.format('parquet')\
    .load('abfss://bronze@storagespotifyexon.dfs.core.windows.net/DimDate')
display(df)

# COMMAND ----------

df_date=spark.readStream.format("cloudfiles")\
    .option('cloudfiles.format','parquet')\
        .option('cloudFiles.schemaLocation','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimDate/checkpoint').option('checkpointLocation','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimDate/checkpoint')\
            .load('abfss://bronze@storagespotifyexon.dfs.core.windows.net/DimDate')


# COMMAND ----------

df_date.writeStream.format('delta')\
    .outputMode("append")\
        .option('checkpointLocation','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimDate/checkpoint_v2')\
            .trigger(once=True)\
                .option('path','abfss://silver@storagespotifyexon.dfs.core.windows.net/DimDate/data')\
                    .toTable('spotify_cata.silver.DimDate')

# COMMAND ----------

# MAGIC %md
# MAGIC # **FactStream**

# COMMAND ----------

df=spark.read.format('parquet')\
    .load('abfss://bronze@storagespotifyexon.dfs.core.windows.net/FactStream')
display(df)

# COMMAND ----------

df_fact=spark.readStream.format("cloudfiles")\
    .option('cloudfiles.format','parquet')\
        .option('cloudFiles.schemaLocation','abfss://silver@storagespotifyexon.dfs.core.windows.net/FactStream/checkpoint').option('checkpointLocation','abfss://silver@storagespotifyexon.dfs.core.windows.net/FactStream/checkpoint')\
            .load('abfss://bronze@storagespotifyexon.dfs.core.windows.net/FactStream')


# COMMAND ----------

df_fact.writeStream.format('delta')\
    .outputMode("append")\
        .option('checkpointLocation','abfss://silver@storagespotifyexon.dfs.core.windows.net/FactStream/checkpoint_v2')\
            .trigger(once=True)\
                .option('path','abfss://silver@storagespotifyexon.dfs.core.windows.net/FactStream/data')\
                    .toTable('spotify_cata.silver.FactStream')