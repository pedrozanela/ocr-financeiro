"""
OCR Financeiro — Configuração centralizada.
Todos os valores são lidos de variáveis de ambiente com fallbacks.

Em produção (Databricks App), os valores vêm do app.yaml.
Em jobs (DABs), os valores vêm dos base_parameters no databricks.yml.
Para dev local: exporte as variáveis de ambiente ou edite os defaults abaixo.
"""
import os

# ---------------------------------------------------------------------------
# Databricks Workspace
# ---------------------------------------------------------------------------
DATABRICKS_HOST = os.environ.get("DATABRICKS_HOST", "")
DATABRICKS_PROFILE = os.environ.get("DATABRICKS_PROFILE", "DEFAULT")
IS_DATABRICKS_APP = bool(os.environ.get("DATABRICKS_APP_NAME"))

# ---------------------------------------------------------------------------
# Unity Catalog
# ---------------------------------------------------------------------------
UC_CATALOG = os.environ.get("UC_CATALOG", "")
UC_SCHEMA = os.environ.get("UC_SCHEMA", "ocr_financeiro")

# Tabelas — Lakebase (PostgreSQL) uses simple names; Delta uses catalog.schema.table
# Arquitetura pos-migracao:
# - REVISOES_TABLE: estado transitorio da revisao em andamento. UI le e escreve. Limpo no Submeter.
# - FEEDBACK_TABLE: append-only, snapshot final no Submeter. Fonte para retreino/avaliacao.
# - CORRECTIONS_TABLE: legado (renomeada para 'correcoes_legado'). Read-only.
_lh = (os.environ.get("LAKEBASE_HOST") or "").strip().lower()
USE_LAKEBASE = bool(_lh) and _lh not in ("none", "disabled", "false", "off")
if USE_LAKEBASE:
    SOURCE_TABLE = "documentos"
    RESULTS_TABLE = "resultados"
    CORRECTIONS_TABLE = "correcoes_legado"
    REVISOES_TABLE = "revisoes_em_andamento"
    FEEDBACK_TABLE = "feedback_llm"
    RESULTS_FINAL_TABLE = "resultados_final"
else:
    SOURCE_TABLE = os.environ.get("SOURCE_TABLE", f"{UC_CATALOG}.{UC_SCHEMA}.documentos")
    RESULTS_TABLE = os.environ.get("RESULTS_TABLE", f"{UC_CATALOG}.{UC_SCHEMA}.resultados")
    CORRECTIONS_TABLE = os.environ.get("CORRECTIONS_TABLE", f"{UC_CATALOG}.{UC_SCHEMA}.correcoes_legado")
    REVISOES_TABLE = os.environ.get("REVISOES_TABLE", f"{UC_CATALOG}.{UC_SCHEMA}.revisoes_em_andamento")
    FEEDBACK_TABLE = os.environ.get("FEEDBACK_TABLE", f"{UC_CATALOG}.{UC_SCHEMA}.feedback_llm")
    RESULTS_FINAL_TABLE = os.environ.get("RESULTS_FINAL_TABLE", f"{UC_CATALOG}.{UC_SCHEMA}.resultados_final")

# Modelo registrado
UC_MODEL_NAME = os.environ.get("UC_MODEL_NAME", f"{UC_CATALOG}.{UC_SCHEMA}.extrator_financeiro")

# Volume para PDFs
PDF_VOLUME_PATH = os.environ.get("PDF_VOLUME_PATH", f"/Volumes/{UC_CATALOG}/{UC_SCHEMA}/documentos_pdf")

# ---------------------------------------------------------------------------
# Serving Endpoint
# ---------------------------------------------------------------------------
OCR_ENDPOINT = os.environ.get("OCR_ENDPOINT", "extrator-financeiro")
OCR_MODEL = os.environ.get("OCR_MODEL", "databricks-claude-sonnet-4-6")
JUDGE_MODEL = os.environ.get("JUDGE_MODEL", "databricks-claude-opus-4-6")

# Chat assistant — Foundation Model API endpoint para o agente conversacional
# no painel de revisão. Reusa OAuth M2M do app, sem secret adicional.
CHAT_MODEL_ENDPOINT = os.environ.get("CHAT_MODEL_ENDPOINT", "databricks-claude-sonnet-4-6")

# ---------------------------------------------------------------------------
# MLflow
# ---------------------------------------------------------------------------
MLFLOW_EXPERIMENT_ID = os.environ.get("MLFLOW_EXPERIMENT_ID", "")

# ---------------------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------------------
FEWSHOT_JOB_ID = int(os.environ.get("FEWSHOT_JOB_ID", "0"))
VISION_JOB_ID  = int(os.environ.get("VISION_JOB_ID",  "0"))

# ---------------------------------------------------------------------------
# Warehouses
# ---------------------------------------------------------------------------
WAREHOUSE_ID = os.environ.get("WAREHOUSE_ID", "")
SERVERLESS_WAREHOUSE_ID = os.environ.get("SERVERLESS_WAREHOUSE_ID", "")


# ---------------------------------------------------------------------------
# Helper
# ---------------------------------------------------------------------------
def get_client():
    from databricks.sdk import WorkspaceClient
    if IS_DATABRICKS_APP:
        return WorkspaceClient()
    return WorkspaceClient(profile=DATABRICKS_PROFILE)
