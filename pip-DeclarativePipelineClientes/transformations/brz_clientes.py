## version  1

# === OPCIÓN A: usar Secrets (recomendado) ===
# sas_token = dbutils.secrets.get(scope="my_scope", key="adls_landing_sas")

# === OPCIÓN B: variable temporal (solo POC) ===
sas_token ="sp=rl&st=2026-01-20T18:37:09Z&se=2027-01-01T02:52:09Z&spr=https&sv=2024-11-04&sr=c&sig=m3tRQUjEaG5kav3Tm%2FVOpwDx1uOu8w9i0JWJSbC9DqQ%3D"

storage_account = "stglandingdeclarative"

spark.conf.set(f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net", "SAS")
spark.conf.set(f"fs.azure.sas.token.provider.type.{storage_account}.dfs.core.windows.net",
               "org.apache.hadoop.fs.azurebfs.sas.FixedSASTokenProvider")
spark.conf.set(f"fs.azure.sas.fixed.token.{storage_account}.dfs.core.windows.net", sas_token)


from pyspark import pipelines as dp
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql import functions as F

# Esquema exacto del CSV
schema_clientes = StructType([
    StructField("idCliente",      StringType(), True),
    StructField("NombreCliente",  StringType(), True),
    StructField("FechaNacimento", StringType(), True)  # Mantengo el nombre textual
])

# Ruta base en ADLS Gen2 (abfss)
container  = "landing"
base_path  = f"abfss://{container}@{storage_account}.dfs.core.windows.net/data/brz"

@dp.table(
    name="brz_clientes",
    comment="Streaming table de clientes desde ADLS Gen2 (CSV → Delta)",
    table_properties={"quality": "bronze"}
)
def brz_clientes():
    df = (
        spark.readStream
            .format("cloudFiles")                         # Auto Loader
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.includeExistingFiles", "true")  # backfill inicial
            .option("pathGlobFilter", "Clientes_*.csv")         # Clientes_01.csv, 02, 03, ...
            .schema(schema_clientes)
            .load(base_path)                                  # Nota: el filtro de sufijo va en pathGlobFilter
    )

    # --- Limpieza / parseo de fecha ---
    # Tu formato declarado "YYYY-mm-dddd" no es estándar; para robustez:
    # 1) Quedarnos con los primeros 10 chars (yyyy-MM-dd si la fecha viene así)
    # 2) Probar varios patrones razonables
    fecha_raw = F.when(F.length(F.col("FechaNacimento")) >= 10,
                       F.substring(F.col("FechaNacimento"), 1, 10)) \
                 .otherwise(F.col("FechaNacimento"))

    fecha_normalizada = F.coalesce(
        F.to_date(fecha_raw, "yyyy-MM-dd"),
        F.to_date(fecha_raw, "yyyy/MM/dd"),
        F.to_date(fecha_raw, "dd/MM/yyyy")
    )

    return (
        df.withColumn("FechaNacimento", fecha_normalizada)
    )


## version 2
"""
# === OPCIÓN A: usar Secrets (recomendado) ===
# sas_token = dbutils.secrets.get(scope="my_scope", key="adls_landing_sas")

# === OPCIÓN B: variable temporal (solo POC) ===
sas_token ="sp=rl&st=2026-01-20T18:37:09Z&se=2027-01-01T02:52:09Z&spr=https&sv=2024-11-04&sr=c&sig=m3tRQUjEaG5kav3Tm%2FVOpwDx1uOu8w9i0JWJSbC9DqQ%3D"
sas_token ="sp=rwl&st=2026-03-13T23:12:40Z&se=2027-06-05T07:27:40Z&spr=https&sv=2024-11-04&sr=c&sig=mdaGLzLC3ctOpDmtiZM%2FAeCjuj7pnK4n008Cg8RsQhY%3D"

storage_account = "stglandingdeclarative"

spark.conf.set(f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net", "SAS")
spark.conf.set(f"fs.azure.sas.token.provider.type.{storage_account}.dfs.core.windows.net",
               "org.apache.hadoop.fs.azurebfs.sas.FixedSASTokenProvider")
spark.conf.set(f"fs.azure.sas.fixed.token.{storage_account}.dfs.core.windows.net", sas_token)


from pyspark import pipelines as dp
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
import time

# Función para mover archivos procesados a archive
def mover_a_archive(file_path):

    #Mueve un archivo procesado a la carpeta archive

    try:
        # Definir rutas
        container = "landing"
        base_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net"
        
        # Construir rutas completas
        source_path = file_path
        archive_path = file_path.replace("/data/brz/", "/archive/")
        
        # Crear carpeta archive si no existe
        archive_dir = f"{base_path}/archive/"
        #dbutils.fs.mkdirs(archive_dir)
        
        # Mover el archivo (renombrar)
        dbutils.fs.mv(source_path, archive_path)
        print(f"✅ Archivo movido a archive: {archive_path}")
        
    except Exception as e:
        print(f"❌ Error moviendo archivo {file_path}: {str(e)}")

# Clase listener personalizada para capturar archivos procesados
class ArchivoListener(StreamingQueryListener):
    def onQueryStarted(self, event):
        print(f"🔄 Stream iniciado: {event.name}")
    
    def onQueryProgress(self, event):
        ##Se ejecuta cada vez que avanza el micro-batch
        try:
            # Obtener archivos procesados en este batch
            if hasattr(event.progress, 'sources') and event.progress.sources:
                for source in event.progress.sources:
                    if hasattr(source, 'processedFiles'):
                        for file_path in source.processedFiles:
                            print(f"📄 Archivo procesado detectado: {file_path}")
                            mover_a_archive(file_path)
        except Exception as e:
            print(f"⚠️ Error en listener: {str(e)}")
    
    def onQueryTerminated(self, event):
        print(f"⏹️ Stream terminado: {event}")

# Registrar el listener
spark.streams.addListener(ArchivoListener())

# Esquema exacto del CSV
schema_clientes = StructType([
    StructField("idCliente",      StringType(), True),
    StructField("NombreCliente",  StringType(), True),
    StructField("FechaNacimento", StringType(), True)  # Mantengo el nombre textual
])

# Ruta base en ADLS Gen2 (abfss)
container  = "landing"
base_path  = f"abfss://{container}@{storage_account}.dfs.core.windows.net/data/brz"
archive_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/data/brz/archive/"

# Crear carpeta archive si no existe
#dbutils.fs.mkdirs(archive_path)

@dp.table(
    name="brz_clientes",
    comment="Streaming table de clientes desde ADLS Gen2 (CSV → Delta)",
    table_properties={"quality": "bronze"}
)
def brz_clientes():
    # Configuración de Auto Loader con opción de mover archivos
    df = (
        spark.readStream
            .format("cloudFiles")                         # Auto Loader
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.includeExistingFiles", "true")  # backfill inicial
            .option("pathGlobFilter", "Clientes_*.csv")         # Clientes_01.csv, 02, 03, ...
            .option("cloudFiles.maxFilesPerTrigger", 1)         # Procesar 1 archivo por trigger
            .option("cloudFiles.schemaLocation", f"{base_path}/_schemas")  # Guardar esquemas
            # Opciones para mover archivos (alternativa al listener)
            .option("cloudFiles.outputFileOnCommit", "true")    # Para detectar archivos procesados
            .schema(schema_clientes)
            .load(base_path)
    )

    # --- Limpieza / parseo de fecha ---
    fecha_raw = F.when(F.length(F.col("FechaNacimento")) >= 10,
                       F.substring(F.col("FechaNacimento"), 1, 10)) \
                 .otherwise(F.col("FechaNacimento"))

    fecha_normalizada = F.coalesce(
        F.to_date(fecha_raw, "yyyy-MM-dd"),
        F.to_date(fecha_raw, "yyyy/MM/dd"),
        F.to_date(fecha_raw, "dd/MM/yyyy")
    )

    # Agregar metadatos del archivo de origen
    df_con_metadatos = (df
        .withColumn("FechaNacimento", fecha_normalizada)
        .withColumn("_archivo_origen", F.col("_metadata.file_path"))
        .withColumn("_fecha_procesamiento", F.current_timestamp())
    )
    
    return df_con_metadatos
"""

## version4
# === CONFIGURACIÓN SAS TOKEN (con permisos rwdl) ===
"""
sas_token ="sp=rwl&st=2026-03-13T23:12:40Z&se=2027-06-05T07:27:40Z&spr=https&sv=2024-11-04&sr=c&sig=mdaGLzLC3ctOpDmtiZM%2FAeCjuj7pnK4n008Cg8RsQhY%3D"

storage_account = "stglandingdeclarative"

spark.conf.set(f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net", "SAS")
spark.conf.set(f"fs.azure.sas.token.provider.type.{storage_account}.dfs.core.windows.net",
               "org.apache.hadoop.fs.azurebfs.sas.FixedSASTokenProvider")
spark.conf.set(f"fs.azure.sas.fixed.token.{storage_account}.dfs.core.windows.net", sas_token)

from pyspark import pipelines as dp
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql import functions as F

# Esquema del CSV
schema_clientes = StructType([
    StructField("idCliente",      StringType(), True),
    StructField("NombreCliente",  StringType(), True),
    StructField("FechaNacimento", StringType(), True)
])

# Rutas
container   = "landing"
base_path   = f"abfss://{container}@{storage_account}.dfs.core.windows.net/data/brz"
archive_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/data/brz/archive"

# Crear carpeta archive si no existe
#dbutils.fs.mkdirs(archive_path)

@dp.table(
    name="brz_clientes",
    comment="Streaming table de clientes desde ADLS Gen2 (CSV → Delta)",
    table_properties={"quality": "bronze"}
)
def brz_clientes():
    df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.includeExistingFiles", "true")
            .option("pathGlobFilter", "Clientes_*.csv")
            .option("cloudFiles.maxFilesPerTrigger", 1)
            .option("cloudFiles.schemaLocation", f"{base_path}/_schemas")
            # 🚀 OPCIONES NATIVAS DE AUTO LOADER PARA MOVER ARCHIVOS
            .option("cloudFiles.cleanSource", "MOVE")                        # Mover archivos procesados
            .option("cloudFiles.cleanSource.moveDestination", archive_path)  # Carpeta destino
            .option("cloudFiles.cleanSource.retentionDuration", "0 seconds") # Mover inmediatamente
            .schema(schema_clientes)
            .load(base_path)
            #.withColumn("_metadata", F.metadata())  # Activar metadata de Unity Catalog
    )

    # Procesar fecha: limpiar y convertir
    fecha_raw = F.when(F.length(F.col("FechaNacimento")) >= 10,
                       F.substring(F.col("FechaNacimento"), 1, 10)) \
                 .otherwise(F.col("FechaNacimento"))

    fecha_normalizada = F.coalesce(
        F.to_date(fecha_raw, "yyyy-MM-dd"),
        F.to_date(fecha_raw, "yyyy/MM/dd"),
        F.to_date(fecha_raw, "dd/MM/yyyy")
    )

    # DataFrame final con metadatos y transformaciones
    resultado = (df
        .withColumn("FechaNacimento", fecha_normalizada)
        .withColumn("_archivo_origen", F.col("_metadata.file_path"))
        .withColumn("_nombre_archivo", F.col("_metadata.file_name"))
        .withColumn("_fecha_procesamiento", F.current_timestamp())
        #.drop("_metadata")  # Opcional: eliminar columna metadata original
    )
    
    return resultado
"""



