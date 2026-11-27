# Databricks notebook source
# MAGIC %md
# MAGIC # Publicar extrações do pipeline no Lakebase (app de revisão)
# MAGIC
# MAGIC Segunda tarefa do job `ocr-financeiro-ingestao`, depois do pipeline Lakeflow.
# MAGIC Leva a extração mais recente de cada documento (`silver_resultados` /
# MAGIC `silver_documentos`) para as tabelas transacionais do app no Lakebase.
# MAGIC
# MAGIC Regras de segurança:
# MAGIC - Documento com revisão humana em andamento **e** com resultados no app → não toca
# MAGIC   (o analista usa "Reprocessar" no app, que preserva as revisões).
# MAGIC - Documento sem resultados no app (novo, ou reenviado pelo upload, que limpa os
# MAGIC   resultados antes) → publica.
# MAGIC - Documento sem revisão cujo resultado no app é mais antigo que a extração → atualiza.

# COMMAND ----------

# MAGIC %pip install psycopg2-binary --quiet

# COMMAND ----------

import json

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "ocr_financeiro")
dbutils.widgets.text("lakebase_host", "")
dbutils.widgets.text("lakebase_db", "ocr_financeiro")
dbutils.widgets.text("lakebase_project", "ocr-financeiro")
dbutils.widgets.text("pdf_name", "")  # preenchido pelo upload do app; vazio = todos

CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("schema")
LAKEBASE_HOST = dbutils.widgets.get("lakebase_host").strip()
LAKEBASE_DB = dbutils.widgets.get("lakebase_db").strip() or "ocr_financeiro"
LAKEBASE_PROJECT = dbutils.widgets.get("lakebase_project").strip() or "ocr-financeiro"
PDF_NAME = dbutils.widgets.get("pdf_name").strip()

if not LAKEBASE_HOST:
    dbutils.notebook.exit(json.dumps({"status": "skipped", "motivo": "lakebase_host vazio"}))

# COMMAND ----------

# Extração mais recente por demonstração + texto mais recente por documento
filtro = f"WHERE document_name = '{PDF_NAME.replace(chr(39), chr(39) * 2)}'" if PDF_NAME else ""
resultados = spark.sql(f"""
    SELECT * FROM (
      SELECT *, row_number() OVER (PARTITION BY document_name, tipo_entidade, periodo
                                   ORDER BY extraido_em DESC) AS rn
      FROM {CAT}.{SCH}.silver_resultados {filtro}
    ) WHERE rn = 1
""").collect()
textos = {r["document_name"]: r for r in spark.sql(f"""
    SELECT document_name, document_text, origem FROM (
      SELECT *, row_number() OVER (PARTITION BY document_name ORDER BY texto_em DESC) AS rn
      FROM {CAT}.{SCH}.silver_documentos {filtro}
    ) WHERE rn = 1
""").collect()}

por_doc = {}
for r in resultados:
    por_doc.setdefault(r["document_name"], []).append(r)
print(f"Documentos com extração no pipeline: {len(por_doc)}")

# COMMAND ----------

import psycopg2
from psycopg2.extras import Json
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
endpoint_path = f"projects/{LAKEBASE_PROJECT}/branches/production/endpoints/primary"
if hasattr(w, "postgres"):
    token = w.postgres.generate_database_credential(endpoint=endpoint_path).token
else:
    token = w.api_client.do("POST", "/api/2.0/postgres/credentials", body={"endpoint": endpoint_path}).get("token", "")
user = spark.sql("SELECT current_user()").collect()[0][0]
conn = psycopg2.connect(host=LAKEBASE_HOST, port=5432, dbname=LAKEBASE_DB, user=user,
                        password=token, sslmode="require")
cur = conn.cursor()
cur.execute("SELECT document_name, max(processado_em) FROM resultados GROUP BY document_name")
no_app = dict(cur.fetchall())
cur.execute("SELECT DISTINCT document_name FROM revisoes_em_andamento WHERE status <> 'llm'")
revisados = {r[0] for r in cur.fetchall()}


def valido(reg) -> bool:
    """Demonstração com algum valor de balanço ou DRE (descarta extrações vazias)."""
    ej = json.loads(reg["extracted_json"])
    receita = (ej.get("dre") or {}).get("receita_operacional_liquida") or 0
    return abs(ej.get("ativo_total") or 0) > 0 or abs(receita) > 0


def to_int(v):
    try:
        return int(v) if v not in (None, "") else None
    except (TypeError, ValueError):
        return None


publicados, protegidos, atualizados, vazios = [], [], [], []
for doc, regs in sorted(por_doc.items()):
    regs = [r for r in regs if valido(r)]
    if not regs:
        vazios.append(doc)  # nada a publicar; mantém o que o app já tem
        continue
    extraido_em = max(r["extraido_em"] for r in regs)
    if doc in no_app:
        if doc in revisados:
            protegidos.append(doc)
            continue
        app_ts = no_app[doc]
        if app_ts is not None and app_ts.replace(tzinfo=None) >= extraido_em.replace(tzinfo=None):
            atualizados.append(doc)
            continue
    t = textos.get(doc)
    if t is not None:
        cur.execute("""
            INSERT INTO documentos (document_name, document_text, ingested_at, atualizado_em, atualizado_por)
            VALUES (%s, %s, NOW(), NOW(), 'pipeline')
            ON CONFLICT (document_name) DO UPDATE SET document_text = EXCLUDED.document_text,
                atualizado_em = NOW(), atualizado_por = 'pipeline'
        """, (doc, t["document_text"]))
    cur.execute("DELETE FROM resultados WHERE document_name = %s", (doc,))
    modo = "ai_parse" if (t is None or t["origem"] == "ai_parse") else "texto_importado"
    for r in regs:
        ej = json.loads(r["extracted_json"])
        assessment = ej.pop("_assessment", [])
        usage = ej.pop("_usage", {})
        ident = ej.get("identificacao") or {}
        cur.execute("""
            INSERT INTO resultados (document_name, tipo_entidade, periodo, extracted_json, assessment_json,
                token_usage_json, razao_social, cnpj, tipo_demonstrativo, tipo_documento, numeromeses,
                moeda, escala_valores, processado_em, modelo_versao, modo_extracao)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (document_name, tipo_entidade, periodo) DO NOTHING
        """, (doc, r["tipo_entidade"], r["periodo"], Json(ej), Json(assessment), Json(usage),
              r["razao_social"], r["cnpj"], to_int(ident.get("tipo_demonstrativo")),
              to_int(ident.get("tipo_documento")), to_int(ident.get("numeroMeses")),
              ident.get("moeda"), r["escala_valores"], r["extraido_em"], r["modelo_endpoint"], modo))
    publicados.append(doc)

conn.commit()
conn.close()
resumo = {"publicados": len(publicados), "ja_atualizados": len(atualizados),
          "protegidos_revisao": protegidos, "sem_demonstracao_valida": vazios}
print(json.dumps(resumo, ensure_ascii=False, indent=1))
dbutils.notebook.exit(json.dumps(resumo, ensure_ascii=False))
