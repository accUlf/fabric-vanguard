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
# - *Bronze.Artikel*
# - *Bronze.Buchungszeilen*
# - *Bronze.Kunden*
# - *Bronze.Standorte*
# 
# <br>Source(s)
# - *Artikel.csv*
# - *Buchungszeilen.csv*
# - *Kunden.csv*
# - *Standorte.csv*
# 
# 
# <br>Beschreibung: *Überführen und Transformation der Landing Files (CSV) in die Bronze-Schicht*
# <br>Dokumentation: [*Link*](https://www.google.com)
# 
# <br>Author: *Volker Daniel*
# <br>Co-Author: *Julian Wienecke*
# <br>E-Mail: *v.daniel@accantec.com*
# 
# 
# In this Notebook, we move the Landing Tables into the Bronze Schema. 
# Some transformations are allowed.
# Languages allowed: PySpark, Spark SQL

# CELL ********************

# SQL-Befehl per Spark ausführen
spark.sql("CREATE SCHEMA IF NOT EXISTS Bronze")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

'''
    Write Landing Table Kunden to Bronze Layer
    
'''
file_name = "Kunden"
base_path = "Files/"

table_name = file_name.replace(".csv", "")
file_path = f"{base_path}{file_name}.csv"
#file_path = os.path.join(base_path, file_name,".csv")

print(f"Lade Datei: {file_name} → Speichere als Tabelle: {table_name}")
    
# Lade CSV-Datei als DataFrame
df = spark.read\
    .option("header", "true")\
    .option("inferSchema", "true")\
    .option("delimiter", ";") \
    .csv(file_path)

df_bronze_cleaned = df.toDF(*[c.replace(" ", "_").replace(".", "_") for c in df.columns])

# In neues Schema schreiben
df_bronze_cleaned.write.format("delta").mode("overwrite").save(f"Tables/Bronze/{table_name}")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

'''
    Write Landing Table Standorte to Bronze Layer
    
'''
file_name = "Standorte"
base_path = "Files/"

table_name = file_name.replace(".csv", "")
file_path = f"{base_path}{file_name}.csv"


print(f"Lade Datei: {file_name} → Speichere als Tabelle: {table_name}")
    
# Lade CSV-Datei als DataFrame
df = spark.read\
    .option("header", "true")\
    .option("inferSchema", "true")\
    .option("delimiter", ";") \
    .csv(file_path)

df_bronze_cleaned = df.toDF(*[c.replace(" ", "_").replace(".", "_") for c in df.columns])

# In neues Schema schreiben
df_bronze_cleaned.write.format("delta").mode("overwrite").save(f"Tables/Bronze/{table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

'''
    Write Landing Table Buchungszeilen to Bronze Layer
    
'''
file_name = "Buchungszeilen"
base_path = "Files/"

table_name = file_name.replace(".csv", "")
file_path = f"{base_path}{file_name}.csv"


print(f"Lade Datei: {file_name} → Speichere als Tabelle: {table_name}")
    
# Lade CSV-Datei als DataFrame
df = spark.read\
    .option("header", "true")\
    .option("inferSchema", "true")\
    .option("delimiter", ";") \
    .csv(file_path)

df_bronze_cleaned = df.toDF(*[c.replace(" ", "_").replace(".", "_") for c in df.columns])

# In neues Schema schreiben
df_bronze_cleaned.write.format("delta").mode("overwrite").save(f"Tables/Bronze/{table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

'''
    Write Landing Table Artikel to Bronze Layer
    
'''
file_name = "Artikel"
base_path = "Files/"

table_name = file_name.replace(".csv", "")
file_path = f"{base_path}{file_name}.csv"


print(f"Lade Datei: {file_name} → Speichere als Tabelle: {table_name}")
    
# Lade CSV-Datei als DataFrame
df = spark.read\
    .option("header", "true")\
    .option("inferSchema", "true")\
    .option("delimiter", ";") \
    .csv(file_path)

df_bronze_cleaned = df.toDF(*[c.replace(" ", "_").replace(".", "_") for c in df.columns])

# In neues Schema schreiben
df_bronze_cleaned.write.format("delta").mode("overwrite").save(f"Tables/Bronze/{table_name}")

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
