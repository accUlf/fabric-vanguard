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
# - *Gold.dim_Artikel*
# - *Gold.fact_Buchungszeilen*
# - *Gold.dim_Kunden*
# - *Gold.dim_Standorte*
# - *Gold.dim_Date*
# 
# <br>Source(s)
# - *Silver.Artikel*
# - *Silver.Buchungszeilen*
# - *Silver.Kunden*
# - *Silver.Standorte*
# - *Silver.Date*
# 
# <br>Beschreibung: *Überführen und Transformation der Silver Delta Tabellen in die Gold-Schicht für Bereich "Gerenal"*
# <br>Dokumentation: [*Link*](https://www.google.com)
# 
# <br>Author: *Volker Daniel*
# <br>Co-Author: *Julian Wienecke*
# <br>E-Mail: *v.daniel@accantec.com*


# CELL ********************

from pyspark.sql.functions import col,udf, lit#, #year, month, dayofmonth, dayofweek, \
   # date_format, to_date, weekofyear, quarter, monotonically_increasing_id, expr, last_day, datediff, trunc, min
from pyspark.sql.types import StringType, DoubleType, DateType
import re
#import datetime


spark.sql("CREATE SCHEMA IF NOT EXISTS Gold")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


"""
Creates the artikel dimension for Reporting Application.

Returns:
    DataFrame: dim_artikel
"""

tablename = "Artikel"

table_base_name = f"Silver.{tablename}"
dest_table_name = f"dim_{tablename}"

print(f"Erzeuge Gold-Tabelle: {dest_table_name} aus {table_base_name}")

# Lade Silver-Tabelle
df_source = spark.read.format("delta").load(f"Tables/Silver/{tablename}")
# Beispielhafte Transformation: Type-Konvertierung
df_dest = (
    df_source \
    .withColumn("Base_Price", col("Base_Price").cast("double")) \
    .withColumn("Purchase_Price", col("Purchase_Price").cast("double")) \
    .withColumn("PreferenceM", col("PreferenceM").cast("double"))
)

print(df_dest.columns)

# Speichern in das Silver-Schema (silver)
df_dest.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"Tables/Gold/{dest_table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""
Creates the Kunden Dimension for Reporting Application.

Returns:
    DataFrame: dim_Kunden
"""

tablename = "Kunden"

table_base_name = f"Silver.{tablename}"
dest_table_name = f"dim_{tablename}"

print(f"Erzeuge Gold-Tabelle: {dest_table_name} aus {table_base_name}")

df_source = spark.read.format("delta").load(f"Tables/Silver/{tablename}")

# Beispielhafte Transformation: Entferne le35ere Zeilen und Duplikate
df_dest = (
    df_source
    .dropna(how="all")
    .dropDuplicates()
)


df_dest.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"Tables/Gold/{dest_table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""
Creates the Standorte Dimension for Reporting Application.

Returns:
    DataFrame: dim_standorte
"""


tablename = "Standorte"

table_base_name = f"Silver.{tablename}"
dest_table_name = f"dim_{tablename}"

print(f"Erzeuge Gold-Tabelle: {dest_table_name} aus {table_base_name}")

df_source = spark.read.format("delta").load(f"Tables/Silver/{tablename}")

# Beispielhafte Transformation: Entferne leere Zeilen und Duplikate
df_dest = (
    df_source
    .dropna(how="all")
    .dropDuplicates()
)


df_dest.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"Tables/Gold/{dest_table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


"""
Creates the buchungszeilen Fact-table for Reporting Application.

Returns:
    DataFrame: fakt_buchungszeilen
"""


tablename = "Buchungszeilen"

table_base_name = f"Silver.{tablename}"
dest_table_name = f"fakt_{tablename}"

print(f"Erzeuge Gold-Tabelle: {dest_table_name} aus {table_base_name}")

df_source = spark.read.format("delta").load(f"Tables/Silver/{tablename}")

# Beispielhafte Transformation: Entferne leere Zeilen und Duplikate, Berechnung des Umsatzes
df_dest = (
    df_source
    .dropna(how="all")
    .dropDuplicates()
    .withColumn("Revenue", df_source["SinglePrice"] * df_source["Quantity"])
)

df_dest.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"Tables/Gold/{dest_table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""
Creates the Date Dimension for Reporting Applications.

Returns:
    DataFrame: dim_Date
"""


tablename = "Date"

table_base_name = f"Silver.{tablename}"
dest_table_name = f"dim_{tablename}"

print(f"Erzeuge Gold-Tabelle: {dest_table_name} aus {table_base_name}")

df_source = spark.read.format("delta").load(f"Tables/Silver/{tablename}")

# Beispielhafte Transformation: Entferne leere Zeilen und Duplikate
df_dest = (
    df_source
    .dropna(how="all")
    .dropDuplicates()
)

df_dest.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"Tables/Gold/{dest_table_name}")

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
