
from pyspark import pipelines as dp
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import col, to_date

# === 1) Esquema CSV exacto (tal como llega) ===
schema_clientes = StructType([
    StructField("idCliente",      StringType(), True),
    StructField("NombreCliente",  StringType(), True),
    StructField("FechaNacimento", StringType(), True)  # Mantengo el nombre tal cual lo enviaste
])

# === 2) Parámetros de origen en ADLS Gen2 ===
storage_account = "STORAGE_ACCOUNT"  # <-- REEMPLAZA
container       = "landing"
base_path       = f"abfss://{container}@{storage_account}.dfs.core.windows.net/data/csv"

# Nota: Auto Loader usa path + filtros. Aquí vamos a aceptar solo Clientes_*.csv.
# Para filtrar por sufijo/patrones usa 'pathGlobFilter' (recomendado por Databricks) en conjunto con .load(base_path).
# También podrías usar 'cloudFiles.fileNamePattern' con regex, pero el glob filter es suficiente.
# Ver patrones comunes y uso de pathGlobFilter en la doc. [1](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/patterns)

@dp.table(
    name="brz_clientes",
    comment="Streaming table de clientes desde ADLS Gen2 (CSV → Delta) en bronze.incoming",
    table_properties={"quality": "bronze"}
)
def clientes():
    df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.includeExistingFiles", "true")  # para primer backfill; en siguientes corridas solo tomará lo nuevo
            .option("pathGlobFilter", "Clientes_*.csv")         # acepta Clientes_01.csv, Clientes_02.csv, etc.
            .schema(schema_clientes)                            # mejor esquema explícito que inferSchema
            .load(base_path)
    )
    # Normaliza fecha si viene como yyyy-MM-dd; ajusta el patrón si tu CSV usa otro formato (p.ej. dd/MM/yyyy)
    return df.withColumn("FechaNacimento", to_date(col("FechaNacimento"), "yyyy-MM-dd"))
