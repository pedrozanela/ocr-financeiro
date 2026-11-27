# Databricks notebook source
# MAGIC %md
# MAGIC # Atualizar Modelo com Correções (Few-Shot Feedback Loop)
# MAGIC
# MAGIC Lê correções da tabela, gera few-shot examples, loga nova versão do modelo e atualiza o endpoint.
# MAGIC Pode ser executado manualmente ou agendado como Job semanal.

# COMMAND ----------

# MAGIC %pip install -U "mlflow>=3.18" "openai>=1.0.0" "databricks-sdk>=0.50" "psycopg2-binary>=2.9"
# MAGIC %restart_python

# COMMAND ----------

import json
import os
from collections import defaultdict

# Parametros (injetados via DABs job ou widgets manuais)
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "ocr_financeiro")
# Fonte das correções: feedback_llm no Lakebase (o app só escreve lá).
# Sem lakebase_host → cai para a tabela Delta feedback_llm.
dbutils.widgets.text("lakebase_host", "")
dbutils.widgets.text("lakebase_db", "ocr_financeiro")
dbutils.widgets.text("lakebase_project", "ocr-financeiro")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
LAKEBASE_HOST    = dbutils.widgets.get("lakebase_host").strip()
LAKEBASE_DB      = dbutils.widgets.get("lakebase_db").strip() or "ocr_financeiro"
LAKEBASE_PROJECT = dbutils.widgets.get("lakebase_project").strip() or "ocr-financeiro"

FEEDBACK_TABLE = f"{catalog}.{schema}.feedback_llm"
RESULTS_TABLE = f"{catalog}.{schema}.resultados"
UC_MODEL_NAME = f"{catalog}.{schema}.extrator_financeiro"
ENDPOINT_NAME = f"extrator-financeiro"
try:
    _nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().getOrElse(None)
    WORKSPACE_PATH = "/Workspace" + _nb_path.rsplit("/", 2)[0] if _nb_path else None
except Exception:
    WORKSPACE_PATH = None
if not WORKSPACE_PATH:
    _ws_user = spark.sql("SELECT current_user()").collect()[0][0]
    WORKSPACE_PATH = f"/Workspace/Users/{_ws_user}/.bundle/ocr-financeiro/files"
MAX_EXAMPLES = 20

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Verifica se há correções novas desde a última atualização

# COMMAND ----------

# Correções = última revisão submetida (acao='corrigido') por (doc, campo, te, per),
# com o extracted_json do resultado para recuperar a fonte.
_FEEDBACK_SQL_PG = """
    SELECT f.campo,
           f.valor_llm::text   AS valor_extraido,
           f.valor_final::text AS valor_correto,
           COALESCE(NULLIF(f.tipo_erro_detalhe, ''), f.tipo_erro) AS comentario,
           f.document_name, f.tipo_entidade, f.periodo, f.fonte_llm,
           r.extracted_json
    FROM (
        SELECT DISTINCT ON (document_name, campo, COALESCE(tipo_entidade, ''), COALESCE(periodo, '')) *
        FROM feedback_llm
        WHERE acao = 'corrigido'
        ORDER BY document_name, campo, COALESCE(tipo_entidade, ''), COALESCE(periodo, ''), submetido_em DESC
    ) f
    LEFT JOIN resultados r
      ON r.document_name = f.document_name
     AND COALESCE(r.tipo_entidade, '') = COALESCE(f.tipo_entidade, '')
     AND COALESCE(r.periodo, '') = COALESCE(f.periodo, '')
    ORDER BY f.campo, f.document_name
"""


def _load_corrections_lakebase():
    import psycopg2
    import psycopg2.extras
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    user = spark.sql("SELECT current_user()").collect()[0][0]
    endpoint_path = f"projects/{LAKEBASE_PROJECT}/branches/production/endpoints/primary"
    if hasattr(w, "postgres"):
        token = w.postgres.generate_database_credential(endpoint=endpoint_path).token
    else:
        token = w.api_client.do("POST", "/api/2.0/postgres/credentials", body={"endpoint": endpoint_path}).get("token", "")
    conn = psycopg2.connect(host=LAKEBASE_HOST, port=5432, dbname=LAKEBASE_DB,
                            user=user, password=token, sslmode="require")
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(_FEEDBACK_SQL_PG)
            return [dict(r) for r in cur.fetchall()]
    finally:
        conn.close()


def _load_corrections_delta():
    return [r.asDict() for r in spark.sql(f"""
        SELECT f.campo,
               CAST(f.valor_llm AS STRING)   AS valor_extraido,
               CAST(f.valor_final AS STRING) AS valor_correto,
               COALESCE(NULLIF(f.tipo_erro_detalhe, ''), f.tipo_erro) AS comentario,
               f.document_name, f.tipo_entidade, f.periodo,
               CAST(f.fonte_llm AS STRING) AS fonte_llm,
               r.extracted_json
        FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY document_name, campo, COALESCE(tipo_entidade, ''), COALESCE(periodo, '')
                ORDER BY submetido_em DESC) AS rn
            FROM {FEEDBACK_TABLE}
            WHERE acao = 'corrigido'
        ) f
        LEFT JOIN {RESULTS_TABLE} r
          ON f.document_name = r.document_name
         AND COALESCE(f.tipo_entidade, '') = COALESCE(r.tipo_entidade, '')
         AND COALESCE(f.periodo, '') = COALESCE(r.periodo, '')
        WHERE f.rn = 1
        ORDER BY f.campo, f.document_name
    """).collect()]


if LAKEBASE_HOST:
    print(f"Lendo correções do Lakebase ({LAKEBASE_HOST} / {LAKEBASE_DB})")
    rows = _load_corrections_lakebase()
else:
    print(f"Lendo correções do Delta ({FEEDBACK_TABLE})")
    rows = _load_corrections_delta()

print(f"Total de correções submetidas: {len(rows)}")
if not rows:
    dbutils.notebook.exit("Nenhuma correção encontrada. Modelo não atualizado.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gera few-shot examples

# COMMAND ----------

def categorize_error(campo, valor_extraido, valor_correto, comentario):
    try:
        v_ext = float(valor_extraido)
        v_cor = float(valor_correto)
        if v_cor == 0 and v_ext != 0:
            return "valor_deveria_ser_zero"
        if v_ext != 0 and v_cor != 0:
            ratio = v_ext / v_cor
            if abs(ratio - 1000) < 10 or abs(ratio - 0.001) < 0.0001:
                return "escala_errada"
            if abs(v_ext + v_cor) < 0.01:
                return "sinal_invertido"
    except (ValueError, ZeroDivisionError, TypeError):
        pass
    if comentario:
        lower = comentario.lower()
        if "somar" in lower or "somado" in lower:
            return "faltou_somar_subconta"
        if "subtrair" in lower or "subtraiu" in lower:
            return "faltou_subtrair"
        if "acumulado" in lower or "trimestre" in lower:
            return "periodo_errado"
    return "classificacao_incorreta"


def _fonte_str(v):
    """Fonte pode ser string ou array de FonteItem ({nome, valor, operacao})."""
    if not v:
        return ""
    if isinstance(v, str):
        return v
    return json.dumps(v, ensure_ascii=False)


def get_fonte(extracted_json, campo, fonte_llm=None):
    if fonte_llm:
        if isinstance(fonte_llm, str):
            try:
                fonte_llm = json.loads(fonte_llm)
            except Exception:
                pass
        return _fonte_str(fonte_llm)
    if not extracted_json:
        return ""
    try:
        # Lakebase devolve JSONB já como dict; Delta devolve string
        data = extracted_json if isinstance(extracted_json, dict) else json.loads(extracted_json)
        fontes = data.get("fontes", {})
        if campo in fontes:
            return _fonte_str(fontes[campo])
        last = campo.split(".")[-1]
        for k, v in fontes.items():
            if k.endswith(last):
                return _fonte_str(v)
    except Exception:
        pass
    return ""

# COMMAND ----------

print(f"{len(rows)} correções com contexto")

# COMMAND ----------

# Agrupa por (campo, categoria)
groups = defaultdict(list)
for row in rows:
    cat = categorize_error(
        row["campo"],
        row["valor_extraido"] or "0",
        row["valor_correto"] or "0",
        row["comentario"] or "",
    )
    fonte = get_fonte(row["extracted_json"], row["campo"], row.get("fonte_llm"))
    groups[(row["campo"], cat)].append({
        "document_name": row["document_name"],
        "valor_extraido": row["valor_extraido"],
        "valor_correto": row["valor_correto"],
        "comentario": row["comentario"] or "",
        "fonte": fonte,
    })

# Seleciona top exemplos com diversidade de campos
sorted_groups = sorted(groups.items(), key=lambda x: -len(x[1]))
seen_campos = set()
selected = []
remaining = []

for (campo, cat), items in sorted_groups:
    if campo not in seen_campos and len(selected) < MAX_EXAMPLES:
        seen_campos.add(campo)
        selected.append(((campo, cat), items))
    else:
        remaining.append(((campo, cat), items))

for entry in remaining:
    if len(selected) >= MAX_EXAMPLES:
        break
    selected.append(entry)

# Formata exemplos
examples = []
for (campo, cat), items in selected:
    best = next((i for i in items if i["comentario"] and i["fonte"]), None)
    if not best:
        best = next((i for i in items if i["comentario"]), None)
    if not best:
        best = items[0]

    explicacao = best["comentario"]
    if not explicacao:
        labels = {
            "valor_deveria_ser_zero": f"O valor de {campo.split('.')[-1]} deve ser zero; reclassificar.",
            "faltou_somar_subconta": f"Faltou somar subcontas ao campo {campo}.",
            "escala_errada": f"Erro de escala no campo {campo}.",
            "sinal_invertido": f"Sinal invertido no campo {campo}.",
            "periodo_errado": "Usar valor acumulado, não trimestral.",
        }
        explicacao = labels.get(cat, f"Classificação incorreta no campo {campo}.")

    example = {
        "campo": campo,
        "categoria": cat,
        "frequencia": len(items),
        "valor_errado": best["valor_extraido"],
        "valor_correto": best["valor_correto"],
        "explicacao": explicacao[:200],
    }
    if best["fonte"]:
        example["fonte_doc"] = best["fonte"][:200]
    examples.append(example)

print(f"\n{len(examples)} exemplos gerados:")
for ex in examples:
    print(f"  [{ex['frequencia']}x] {ex['campo']} ({ex['categoria']})")

# COMMAND ----------

# Salva no Volume (compatível com Serverless — sem acesso ao filesystem local)
VOLUME_PATH = f"/Volumes/{catalog}/{schema}/documentos_pdf"
fewshot_json = json.dumps(examples, ensure_ascii=False, indent=2)

fewshot_volume_path = f"{VOLUME_PATH}/few_shot_examples.json"
dbutils.fs.put(fewshot_volume_path, fewshot_json, overwrite=True)
print(f"Few-shot examples salvos em {fewshot_volume_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Loga nova versão do modelo

# COMMAND ----------

import mlflow
from mlflow.models.signature import ModelSignature
from mlflow.types.schema import Schema, ColSpec
from databricks.sdk import WorkspaceClient

# Config atual do endpoint (definida pelo register_model): preservada no update.
_w = WorkspaceClient()
_current = _w.serving_endpoints.get(ENDPOINT_NAME).config.served_entities[0]
CURRENT_ENV = dict(_current.environment_vars or {})
OCR_MODEL = CURRENT_ENV.get("OCR_MODEL", "")
USE_GATEWAY = OCR_MODEL.count(".") >= 2
print(f"Endpoint atual: entity={_current.name} v{_current.entity_version} size={_current.workload_size} "
      f"scale_to_zero={_current.scale_to_zero_enabled} env={sorted(CURRENT_ENV)}")
print(f"LLM: {OCR_MODEL or '(default do agent.py)'} via {'Unity Gateway' if USE_GATEWAY else 'serving-endpoints'}")

mlflow.set_registry_uri("databricks-uc")

_exp_name = f"/Users/{spark.sql('SELECT current_user()').collect()[0][0]}/ocr-financeiro"
mlflow.set_experiment(_exp_name)
EXPERIMENT_ID = mlflow.get_experiment_by_name(_exp_name).experiment_id
print(f"Experimento: {_exp_name} (ID: {EXPERIMENT_ID})")

# Artifacts ficam no workspace path (acessível via /Workspace)
AGENT_FILE  = f"{WORKSPACE_PATH}/model/agent.py"
SCHEMA_FILE = f"{WORKSPACE_PATH}/model/output_schema.json"
DEPARA_FILE = f"{WORKSPACE_PATH}/model/depara.json"
REGRAS_FILE = f"{WORKSPACE_PATH}/model/regras_classificacao.json"

# Few-shot vem do Volume (salvo no step anterior)
FEWSHOT_FILE = fewshot_volume_path if examples else None

signature = ModelSignature(
    inputs=Schema([ColSpec(type="string", name="text")]),
    outputs=Schema([ColSpec(type="string", name="output")]),
)

artifacts = {
    "output_schema": SCHEMA_FILE,
    "depara": DEPARA_FILE,
    "regras_classificacao": REGRAS_FILE,
}
if FEWSHOT_FILE:
    artifacts["few_shot_examples"] = FEWSHOT_FILE

print(f"Logando modelo com {len(artifacts)} artifacts...")
with mlflow.start_run(experiment_id=EXPERIMENT_ID, run_name="auto-fewshot-update") as run:
    model_info = mlflow.pyfunc.log_model(
        artifact_path="agent",
        python_model=AGENT_FILE,
        artifacts=artifacts,
        pip_requirements=[
            "openai>=1.0.0",
            f"mlflow=={mlflow.__version__}",
            "databricks-sdk>=0.50",
        ],
        registered_model_name=UC_MODEL_NAME,
        signature=signature,
        # Sem resources: a credencial do LLM vem das env vars do endpoint
        # (preservadas abaixo), igual ao register_model.
    )
    print(f"Run ID: {run.info.run_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Atualiza endpoint

# COMMAND ----------

from mlflow.tracking import MlflowClient

client = MlflowClient(registry_uri="databricks-uc")
versions = client.search_model_versions(f"name='{UC_MODEL_NAME}'")
latest_version = max(int(v.version) for v in versions)
print(f"Nova versão: {latest_version}")

# COMMAND ----------

import requests

host = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiUrl().getOrElse(None)
token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().getOrElse(None)

# Preserva nome do served entity, tamanho, scale-to-zero e env vars (OCR_MODEL,
# DATABRICKS_HOST, referências a secrets) — antes o update apagava tudo isso.
config = {
    "served_entities": [{
        "name": _current.name,
        "entity_name": UC_MODEL_NAME,
        "entity_version": str(latest_version),
        "workload_size": getattr(_current.workload_size, "value", _current.workload_size) or "Large",
        "scale_to_zero_enabled": bool(_current.scale_to_zero_enabled),
        "environment_vars": CURRENT_ENV,
    }]
}

resp = requests.put(
    f"{host}/api/2.0/serving-endpoints/{ENDPOINT_NAME}/config",
    headers={"Authorization": f"Bearer {token}"},
    json=config,
)
print(f"Endpoint update: {resp.status_code}")
if resp.ok:
    print(f"Endpoint '{ENDPOINT_NAME}' atualizado para v{latest_version}")
else:
    print(f"Erro: {resp.text[:500]}")

# COMMAND ----------

dbutils.notebook.exit(json.dumps({
    "status": "ok",
    "version": latest_version,
    "examples": len(examples),
    "corrections": len(rows),
}))
