

import dlt
from pyspark.sql.functions import col, lower, trim

@dlt.table(
    name="slv_clientes",
    comment="Limpieza/transformación a partir de bronze",
    table_properties={"quality": "silver"}
)
def slv_clientes():
    # Esta es la dependencia: leemos la tabla bronze en modo streaming
    src = dlt.read_stream("bronze.bronze.brz_clientes")
    return (
        src
        .select(
            "idCliente",
            "nombreCliente",
            "FechaNacimento"
        )
        .where(col("idCliente").isNotNull())
    )


