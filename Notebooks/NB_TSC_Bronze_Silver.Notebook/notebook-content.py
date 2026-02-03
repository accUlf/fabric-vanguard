# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "8bc3b07a-7138-4602-95c4-f78f0ef32f99",
# META       "default_lakehouse_name": "LH_FABRIC_DEMO_Allgemein",
# META       "default_lakehouse_workspace_id": "6984ae31-fc6c-4b2b-a0b9-7aed081e3e86",
# META       "known_lakehouses": [
# META         {
# META           "id": "8bc3b07a-7138-4602-95c4-f78f0ef32f99"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

#  
# <br>Stage: *_ENTW*
# 
# <br>Destination(s) 
# - *Silver.Artikel*
# - *Silver.Buchungszeilen*
# - *Silver.Kunden*
# - *Silver.Standorte*
# - *Silver.Date*
# 
# <br>Source(s)
# - *Bronze.Artikel*
# - *Bronze.Buchungszeilen*
# - *Bronze.Kunden*
# - *Bronze.Standorte*
# 
# 
# <br>Beschreibung: *Überführen und Transformation der Bronze Delta Tabellen in die Silber-Schicht*
# <br>Dokumentation: [*Link*](https://www.google.com)
# 
# <br>Author: *Volker Daniel*
# <br>Co-Author: *Julian Wienecke*
# <br>E-Mail: *v.daniel@accantec.com*


# CELL ********************

from pyspark.sql.functions import udf, min, max, col, year, month, dayofmonth, dayofweek, weekofyear, quarter, date_format, last_day, datediff, expr, lit, monotonically_increasing_id
from pyspark.sql.types import StringType, DoubleType
import re
import datetime


spark.sql("CREATE SCHEMA IF NOT EXISTS Silver")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""
Creates the Artikel Table from Bronze Layer

Returns:
    DataFrame: Artikel
"""


tablename = "Artikel"

table_base_name = f"Bronze.{tablename}"
silver_table_name = f"Silver.{tablename}"

print(f"Erzeuge Silver-Tabelle: {silver_table_name} aus {table_base_name}")

# Lade Silver-Tabelle
#df_bronze = spark.table(f"Tables/Bronze/{tablename}")
df_bronze = spark.read.format("delta").load(f"Tables/Bronze/{tablename}")
# Beispielhafte Transformation: Entferne leere Zeilen und Duplikate
df_silver = (
    df_bronze
    .dropna(how="all")
    .dropDuplicates()
)

print(df_silver.columns)

# Speichern in das Silver-Schema (silver)
df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"Tables/Silver/{tablename}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""
Creates the Buchungszeilen Table from Bronze Layer

Returns:
    DataFrame: Buchungszeilen
"""

tablename = "Buchungszeilen"

table_base_name = f"Bronze.{tablename}"
silver_table_name = f"Silver.{tablename}"

print(f"Erzeuge Silver-Tabelle: {silver_table_name} aus {table_base_name}")


df_bronze = spark.read.format("delta").load(f"Tables/Bronze/{tablename}")

# Beispielhafte Transformation: Entferne leere Zeilen und Duplikate
df_silver = (
    df_bronze
    .dropna(how="all")
    .dropDuplicates()
)

print(df_silver.columns)

# Speichern in das Silver-Schema (silver)
df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"Tables/Silver/{tablename}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""
Creates the Kunden Table from Bronze Layer

Returns:
    DataFrame: Kunden
"""

tablename = "Kunden"

table_base_name = f"Bronze.{tablename}"
silver_table_name = f"Silver.{tablename}"

print(f"Erzeuge Silver-Tabelle: {silver_table_name} aus {table_base_name}")

df_bronze = spark.read.format("delta").load(f"Tables/Bronze/{tablename}")

# Beispielhafte Transformation: Entferne leere Zeilen und Duplikate
df_silver = (
    df_bronze
    .dropna(how="all")
    .dropDuplicates()
)

print(df_silver.columns)

# Speichern in das Silver-Schema (silver)
df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"Tables/Silver/{tablename}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""
Creates the Standorte Table from Bronze Layer

Returns:
    DataFrame: Standorte
"""


tablename = "Standorte"

table_base_name = f"Bronze.{tablename}"
silver_table_name = f"Silver.{tablename}"

print(f"Erzeuge Silver-Tabelle: {silver_table_name} aus {table_base_name}")

df_bronze = spark.read.format("delta").load(f"Tables/Bronze/{tablename}")

# Beispielhafte Transformation: Entferne leere Zeilen und Duplikate
df_silver = (
    df_bronze
    .dropna(how="all")
    .dropDuplicates()
)

print(df_silver.columns)

# Speichern in das Silver-Schema (silver)
df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"Tables/Silver/{tablename}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


"""
Creates the Date Dimension for Reporting Application.

In the baseline Case, we retrieve the min Dates from silver.Buchungszeilen table and take the start of the earliest year.
We then retrieve the max Dates from silver.Buchungszeilen table and take the end of the next year as max date.


Returns:
    DataFrame: Date
"""

dest_table_name = "Date"

# Get Min and Max dates from Buchungszeilen
df_source = spark.read.format("delta").load(f"Tables/Silver/Buchungszeilen")

# Find earliest date from column "Posting_Date"
min_date_row = df_source.select(min("Posting_Date").alias("min_date")).collect()[0]
max_date_row = df_source.select(max("Posting_Date").alias("max_date")).collect()[0]
min_date = min_date_row["min_date"]
max_date = max_date_row["max_date"]

# Set Start Date as start of earliest year 
start_year = min_date.year
start_date = datetime.date(start_year, 1, 1)

# Set End date 
end_year = max_date.year + 1
end_date = datetime.date(end_year, 12, 31)


# List Dates
delta = end_date - start_date
date_list = [(start_date + datetime.timedelta(days=i),) for i in range(delta.days + 1)]

# Create DataFrame
df_dim = spark.createDataFrame(date_list, ["Date"])

# Add Attributes
df_dim = df_dim \
    .withColumn("Jahr", year("Date")) \
    .withColumn("Monat", month("Date")) \
    .withColumn("Tag", dayofmonth("Date")) \
    .withColumn("Kalenderwoche", weekofyear("Date")) \
    .withColumn("Wochentag", dayofweek("Date")) \
    .withColumn("Wochentag_Name", date_format(col("Date"), "EEEE")) \
    .withColumn("Monat_Name", date_format(col("Date"), "MMMM")) \
    .withColumn("Quartal", quarter("Date")) \
    .withColumn("Monatsende", last_day("Date")) \
    .withColumn("Tag_im_Jahr", datediff("Date", expr("trunc(Date, 'year')")) + lit(1)) \
    .withColumn("JahrMonat", date_format(col("Date"), "yyyy-MM")) \
    .withColumn("JahrQuartal", expr("concat(Jahr, '-Q', Quartal)")) \
    .withColumn("Date_ID", monotonically_increasing_id())

# Sort Columns
df_dim = df_dim.select("Date_ID", "Date", "Jahr", "Monat", "Monat_Name", "Quartal", "JahrQuartal",
                       "Kalenderwoche", "Wochentag", "Wochentag_Name", "Tag", "Tag_im_Jahr", "JahrMonat", "Monatsende")



df_dim.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"Tables/Silver/{dest_table_name}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
