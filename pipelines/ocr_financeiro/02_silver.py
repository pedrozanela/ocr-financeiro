"""Silver — texto unificado, extração estruturada pelo modelo e um registro por
empresa x exercício x entidade.

  silver_documentos   ← append flows: PDF (ai_parse_document) + texto importado
  silver_extracoes    ← ai_query no endpoint do modelo MLflow `extrator-financeiro`
                        (Claude via Unity Gateway, de-para + 23 regras + pós-processamento)
  silver_resultados   ← explode do JSON: uma linha por demonstração extraída
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

ENDPOINT = spark.conf.get("ocr.endpoint")
MAX_CHARS = 300_000  # mesmo limite de payload dos notebooks

# ── Texto unificado (fan-in de duas origens) ───────────────────────────────────
dp.create_streaming_table(
    name="silver_documentos",
    comment="Texto de cada demonstração, venha de PDF (ai_parse_document) ou de texto importado.",
    expect_all_or_drop={"texto_extraido": "document_text IS NOT NULL AND length(document_text) > 50"},
)


@dp.append_flow(target="silver_documentos", name="texto_de_pdf")
def texto_de_pdf():
    return (
        spark.readStream.table("bronze_pdfs")
        .withColumn("parsed", F.expr("ai_parse_document(content)"))
        .select(
            "document_name",
            F.concat_ws("\n\n", F.expr(
                "transform(try_cast(parsed:document:elements AS ARRAY<VARIANT>), e -> try_cast(e:content AS STRING))"
            )).alias("document_text"),
            F.expr("size(try_cast(parsed:document:pages AS ARRAY<VARIANT>))").alias("paginas"),
            F.lit("ai_parse").alias("origem"),
            F.current_timestamp().alias("texto_em"),
        )
    )


@dp.append_flow(target="silver_documentos", name="texto_importado")
def texto_importado():
    return spark.readStream.table("bronze_textos").select(
        "document_name",
        "document_text",
        F.lit(None).cast("int").alias("paginas"),
        F.lit("texto_importado").alias("origem"),
        F.current_timestamp().alias("texto_em"),
    )


# ── Extração estruturada (modelo servido no Model Serving) ─────────────────────
@dp.table(
    name="silver_extracoes",
    comment=f"Resposta do modelo {ENDPOINT} por documento (JSON com todas as demonstrações encontradas no PDF).",
)
@dp.expect("extracao_sem_erro", "erro IS NULL")
def silver_extracoes():
    resposta = F.expr(
        f"ai_query('{ENDPOINT}', named_struct('text', substring(document_text, 1, {MAX_CHARS})), "
        "returnType => 'STRING', failOnError => false)"
    )
    return (
        spark.readStream.table("silver_documentos")
        .withColumn("resposta", resposta)
        .select(
            "document_name",
            "origem",
            F.col("resposta.result").alias("resultado"),
            F.col("resposta.errorMessage").alias("erro"),
            F.lit(ENDPOINT).alias("modelo_endpoint"),
            F.current_timestamp().alias("extraido_em"),
        )
    )


# ── Uma linha por demonstração (empresa x exercício x entidade) ────────────────
@dp.table(
    name="silver_resultados",
    comment="Uma linha por demonstração extraída (empresa x data-base x tipo de entidade), JSON completo em extracted_json.",
)
@dp.expect_or_drop("data_base_presente", "periodo IS NOT NULL")
def silver_resultados():
    registros = (
        spark.readStream.table("silver_extracoes")
        .where("erro IS NULL AND resultado IS NOT NULL")
        .withColumn("registro", F.explode(F.from_json("resultado", "ARRAY<STRING>")))
    )
    return registros.select(
        "document_name",
        "origem",
        F.expr("upper(registro:tipo_entidade::string)").alias("tipo_entidade"),
        F.expr("left(registro:identificacao.periodo::string, 10)").alias("periodo"),
        F.expr("trim(registro:razao_social::string)").alias("razao_social"),
        F.expr("registro:cnpj::string").alias("cnpj"),
        F.expr("upper(registro:identificacao.escala_valores::string)").alias("escala_valores"),
        F.col("registro").alias("extracted_json"),
        "modelo_endpoint",
        "extraido_em",
    )
