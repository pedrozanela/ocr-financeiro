"""Bronze — ingestão incremental com Auto Loader (Lakeflow Spark Declarative Pipelines).

Duas origens no Unity Catalog Volume:
  * PDFs que chegam pelo app (upload) ou em lote:        ${ocr.volume_pdfs}/*.pdf
  * Textos já extraídos fora do Databricks (parquet com
    document_name, document_text), ex.: carga histórica:  ${ocr.landing_texto}/

Cada arquivo é lido uma única vez (checkpoint do pipeline). Um PDF reenviado com o
mesmo nome é reprocessado (cloudFiles.allowOverwrites).
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

VOLUME_PDFS = spark.conf.get("ocr.volume_pdfs")
LANDING_TEXTO = spark.conf.get("ocr.landing_texto")


@dp.table(
    name="bronze_pdfs",
    comment="PDFs de demonstrações financeiras recebidos no Volume (conteúdo binário + metadados). Auto Loader, binaryFile.",
)
@dp.expect_or_drop("arquivo_nao_vazio", "tamanho_bytes > 0")
def bronze_pdfs():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.pdf")
        .option("cloudFiles.allowOverwrites", "true")
        .load(VOLUME_PDFS)
        .select(
            # _metadata.file_name vem URL-encoded ("CM%20COMERCIO...") — decodifica para casar
            # com o nome usado pelo app e pelas demais tabelas
            F.expr("url_decode(_metadata.file_name)").alias("document_name"),
            F.col("_metadata.file_path").alias("caminho"),
            F.col("length").alias("tamanho_bytes"),
            F.col("modificationTime").alias("arquivo_modificado_em"),
            F.col("content"),
            F.current_timestamp().alias("ingerido_em"),
        )
    )


@dp.table(
    name="bronze_textos",
    comment="Textos de demonstrações já extraídos fora do Databricks (carga histórica). Auto Loader, parquet.",
)
@dp.expect_or_drop("texto_presente", "document_text IS NOT NULL AND length(document_text) > 0")
def bronze_textos():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .load(LANDING_TEXTO)
        .select(
            F.col("document_name"),
            F.col("document_text"),
            F.col("_metadata.file_path").alias("caminho"),
            F.current_timestamp().alias("ingerido_em"),
        )
    )
