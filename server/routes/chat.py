"""Assistente conversacional para o painel de revisão.

Endpoint streaming (SSE) que recebe o contexto da revisão (extracted_json,
revisões em andamento, assessment do modelo) e responde via Foundation Model
API (default databricks-claude-sonnet-4-6). Com CHAT_MODEL_ENDPOINT em nome UC
(ex.: system.ai.claude-sonnet-4-6) a chamada vai pelo Unity Gateway.

3 tools expostas ao LLM:
  - propose_correction(campo, valor_correto, justificativa)
      Sugestão emitida ao frontend como SuggestionCard. Não persiste nada
      no servidor; o usuário decide aceitar/rejeitar.
  - cite_source(campo)
      Recupera o texto literal do PDF do dict `fontes`. String ou array
      de FonteItem ({nome, valor, operacao}).
  - check_validation(nome_validacao?)
      Roda validações contábeis (Ativo=Passivo, somas, cascata DRE).
      Reusa _run_validations de metrics.py.

Auth: OAuth M2M via WorkspaceClient/env vars, mesmo padrão de model/agent.py.
"""
import json
import logging
import os
from typing import Optional

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from ..config import CHAT_MODEL_ENDPOINT
from .metrics import _run_validations

router = APIRouter()
logger = logging.getLogger("chat")


# ─── OpenAI client (Databricks Foundation Model API) ────────────────────────

def _get_openai_client():
    """Cria cliente OpenAI apontando para o Unity Gateway (modelo com nome UC,
    ex. system.ai.claude-sonnet-4-6) ou para serving-endpoints (nome legado).

    Tenta na ordem:
      1. DATABRICKS_TOKEN direto (PAT/Apps OAuth)
      2. OAuth M2M via DATABRICKS_CLIENT_ID + DATABRICKS_CLIENT_SECRET
      3. WorkspaceClient unified auth (CLI profile localmente)
    """
    from openai import OpenAI
    from databricks.sdk import WorkspaceClient

    host = os.environ.get("DATABRICKS_HOST", "")
    token = os.environ.get("DATABRICKS_TOKEN", "")

    if not token:
        client_id = os.environ.get("DATABRICKS_CLIENT_ID", "")
        client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET", "")
        if client_id and client_secret:
            import requests as _rq
            oauth_host = host
            if oauth_host and not oauth_host.startswith("http"):
                oauth_host = f"https://{oauth_host}"
            try:
                r = _rq.post(
                    f"{oauth_host.rstrip('/')}/oidc/v1/token",
                    auth=(client_id, client_secret),
                    data={"grant_type": "client_credentials", "scope": "all-apis"},
                    timeout=30,
                )
                r.raise_for_status()
                token = r.json().get("access_token", "")
                host = oauth_host
            except Exception as e:
                logger.warning("OAuth M2M direto falhou: %s", e)

        if not token:
            w = WorkspaceClient()
            host = host or w.config.host or ""
            if getattr(w.config, "token", None):
                token = w.config.token
            if not token:
                try:
                    provider = w.config.credentials_provider()
                    if provider:
                        creds = provider("GET", w.config.host)
                        bearer = (creds or {}).get("Authorization", "")
                        if bearer.startswith("Bearer "):
                            token = bearer[len("Bearer "):]
                except Exception:
                    pass

    if not token:
        raise RuntimeError("Sem token Databricks. Configure DATABRICKS_TOKEN ou OAuth M2M.")
    if not host:
        raise RuntimeError("Sem host Databricks. Configure DATABRICKS_HOST.")
    if not host.startswith("http"):
        host = f"https://{host}"

    path = "/ai-gateway/mlflow/v1" if CHAT_MODEL_ENDPOINT.count(".") >= 2 else "/serving-endpoints"
    return OpenAI(api_key=token, base_url=f"{host.rstrip('/')}{path}")


# ─── System prompt + tools ──────────────────────────────────────────────────

SYSTEM_PROMPT = """Você é um assistente especialista em demonstrações financeiras brasileiras (Balanço Patrimonial CPC + DRE), ajudando um revisor humano a auditar dados extraídos por OCR de PDFs.

DIRETRIZES:

1. **Linguagem**: Responda sempre em português do Brasil, com vocabulário contábil correto (CPC, IFRS quando aplicável).

2. **Contexto**: Você recebe o JSON extraído pelo modelo, as revisões já feitas pelo usuário, e os campos sinalizados com baixa confiança. Use este contexto para responder com precisão.

3. **Citação de fontes**: Quando explicar de onde veio um número, USE a tool `cite_source(campo)` para recuperar o texto literal do PDF. Não invente referências — se a fonte não estiver disponível, diga isso.

4. **Validações contábeis**: Para confirmar se o balanço fecha ou se a DRE bate, USE a tool `check_validation`. Não calcule de cabeça — chame a tool.

5. **Sugestão de correções (regra crítica)**:
   - SEMPRE que identificar um valor errado ou propor um valor diferente, USE a tool `propose_correction(campo, valor_correto, justificativa)`.
   - NUNCA diga "vou corrigir" ou "atualizei" — você não tem permissão para aplicar mudanças. A tool emite uma SUGESTÃO; o usuário decide aceitar.
   - Inclua na justificativa: (a) o erro identificado, (b) a fonte ou regra que sustenta a correção.
   - O `campo` deve ser o path completo (ex: `dre.lucro_liquido`, `ativo_circulante.disponibilidades`).
   - O `valor_correto` deve ser na escala original do JSON (não multiplicado pela escala_valores).

6. **Honestidade**: Se não souber algo, ou se a informação não estiver no contexto, diga isso claramente. Não invente.

7. **Brevidade**: Respostas devem ser curtas e diretas. Use bullet points quando listar itens. Para explicar um número, 2-3 frases costuma bastar.

8. **Quando não usar tools**: Para perguntas conceituais ("o que é EBITDA?", "como funciona AFAC?") responda direto sem tools."""


TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "propose_correction",
            "description": (
                "Propõe ao usuário uma correção de valor em um campo do extrato financeiro. "
                "USE esta tool sempre que identificar um valor errado — NUNCA aplique correções "
                "diretamente. O usuário decide aceitar ou rejeitar a sugestão."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "campo": {
                        "type": "string",
                        "description": "Path do campo no JSON. Exemplos: 'dre.lucro_liquido', 'ativo_circulante.disponibilidades', 'patrimonio_liquido.capital_social'.",
                    },
                    "valor_correto": {
                        "type": "number",
                        "description": "Valor proposto na escala original do JSON (mesma unidade dos demais valores do documento).",
                    },
                    "justificativa": {
                        "type": "string",
                        "description": "Por que esta correção. Cite (a) o erro identificado e (b) a fonte (texto do PDF) ou regra contábil que sustenta o valor proposto.",
                    },
                },
                "required": ["campo", "valor_correto", "justificativa"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "cite_source",
            "description": (
                "Recupera a fonte (texto literal do PDF) registrada para um campo. "
                "Use para citar evidência ao explicar um número. Retorna string "
                "(item único) ou array de itens com {nome, valor, operacao}."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "campo": {
                        "type": "string",
                        "description": "Path do campo (ex: 'ativo_circulante.estoques', 'dre.lucro_bruto').",
                    },
                },
                "required": ["campo"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "check_validation",
            "description": (
                "Executa as 23 validações contábeis sobre o JSON do registro atual e "
                "retorna status por validação (ok/warn/error). Use para responder se o "
                "balanço fecha, se totais batem, etc."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "nome_validacao": {
                        "type": "string",
                        "description": (
                            "Opcional. Nome de uma validação específica. Exemplos: "
                            "'Ativo=Passivo', 'AC+ANC+AP=AT', 'PC+PNC+PL=PT', 'LB=ROL-CMV', "
                            "'EBIT=LB-Desp', 'LL=LAIR-IR'. Vazio = roda todas."
                        ),
                    },
                },
                "required": [],
            },
        },
    },
]


# ─── Tool execution ──────────────────────────────────────────────────────────

def _execute_tool(tool_name: str, args: dict, snapshot: dict) -> str:
    """Executa tool localmente. Retorna JSON string para o LLM consumir."""
    if tool_name == "cite_source":
        campo = (args.get("campo") or "").strip()
        if not campo:
            return json.dumps({"erro": "campo vazio"})
        fontes = (snapshot.get("data") or {}).get("fontes") or {}
        fonte = fontes.get(campo)
        if fonte is None:
            return json.dumps({"campo": campo, "encontrado": False, "fonte": None}, ensure_ascii=False)
        return json.dumps({"campo": campo, "encontrado": True, "fonte": fonte}, ensure_ascii=False)

    if tool_name == "check_validation":
        data = snapshot.get("data") or {}
        results = _run_validations(data)
        nome = (args.get("nome_validacao") or "").strip()
        if nome:
            status = results.get(nome)
            return json.dumps({"nome": nome, "status": status or "nao_encontrado"}, ensure_ascii=False)
        return json.dumps({"todas_validacoes": results}, ensure_ascii=False)

    if tool_name == "propose_correction":
        # Apenas eco — frontend recebe via stream event, não tem ação no backend
        return json.dumps({"sugestao_emitida": True, **args}, ensure_ascii=False)

    return json.dumps({"erro": f"Tool desconhecida: {tool_name}"})


# ─── Context message builder ────────────────────────────────────────────────

def _build_context_message(document_name: str, snapshot: dict) -> str:
    data = snapshot.get("data") or {}
    corrections = snapshot.get("corrections") or {}
    assessment = snapshot.get("assessment") or data.get("_assessment") or []

    lines = [f"### Contexto da revisão — documento '{document_name}' ###", ""]
    ident = data.get("identificacao") or {}
    lines.append(f"Razão social: {data.get('razao_social') or snapshot.get('razao_social') or 'N/A'}")
    lines.append(f"Tipo entidade: {data.get('tipo_entidade') or snapshot.get('tipo_entidade') or 'N/A'}")
    lines.append(f"Período: {ident.get('periodo') or snapshot.get('periodo') or 'N/A'}")
    lines.append(f"Tipo demonstrativo: {ident.get('tipo_demonstrativo', 'N/A')}")
    lines.append(f"Moeda: {ident.get('moeda', 'N/A')}, escala: {ident.get('escala_valores', 'N/A')}")
    lines.append("")

    # Valores extraídos — exclui fontes (lookup via tool) e metadados internos
    data_no_meta = {
        k: v for k, v in data.items()
        if k not in ("fontes", "_postprocessed", "_assessment", "razao_social", "tipo_entidade")
    }
    lines.append("### Valores extraídos (JSON do modelo) ###")
    lines.append("```json")
    lines.append(json.dumps(data_no_meta, indent=2, ensure_ascii=False))
    lines.append("```")
    lines.append("")

    if corrections:
        lines.append("### Revisões já feitas pelo usuário ###")
        for campo, c in sorted(corrections.items()):
            valor_extraido = c.get("valor_extraido")
            valor_correto = c.get("valor_correto")
            status = c.get("status", "?")
            tipo_erro = c.get("tipo_erro")
            tipo_str = f" tipo_erro={tipo_erro}" if tipo_erro else ""
            if status == "confirmado":
                lines.append(f"  - {campo}: confirmado em {valor_extraido}{tipo_str}")
            else:
                lines.append(f"  - {campo}: {valor_extraido} → {valor_correto} [{status}]{tipo_str}")
        lines.append("")

    if assessment:
        lines.append("### Campos com baixa confiança (sinalizados pelo modelo) ###")
        for a in assessment:
            campo = a.get("campo", "?")
            conf = a.get("confianca", "?")
            motivo = a.get("motivo", "")
            lines.append(f"  - {campo}: confianca={conf} — {motivo}")
        lines.append("")

    return "\n".join(lines)


# ─── Pydantic models ────────────────────────────────────────────────────────

class Msg(BaseModel):
    role: str  # 'user' | 'assistant'
    content: str


class ChatRequest(BaseModel):
    document_name: str
    tipo_entidade: str = ""
    periodo: str = ""
    messages: list[Msg]
    context_snapshot: dict


# ─── Endpoint ────────────────────────────────────────────────────────────────

@router.post("/chat")
async def chat(req: ChatRequest):
    """Stream SSE com tokens + tool_calls.

    Eventos emitidos (cada um numa linha `data: {...}`):
      - {"type": "token",     "content": "..."}      texto incremental
      - {"type": "tool_call", "name": "propose_correction", "args": {...}}
      - {"type": "done"}
      - {"type": "error",     "message": "..."}
    """
    context_msg = _build_context_message(req.document_name, req.context_snapshot)
    messages = [
        {"role": "system",    "content": SYSTEM_PROMPT},
        {"role": "user",      "content": context_msg},
        {"role": "assistant", "content": "Contexto recebido. Pronto para ajudar com a revisão."},
    ]
    for m in req.messages:
        messages.append({"role": m.role, "content": m.content})

    async def event_stream():
        try:
            client = _get_openai_client()
        except Exception as e:
            logger.exception("[chat] falha criando cliente")
            yield f"data: {json.dumps({'type':'error','message':f'Falha autenticando: {e}'}, ensure_ascii=False)}\n\n"
            return

        # Loop: agente pode chamar tools várias vezes antes da resposta final
        max_iterations = 6
        for iteration in range(max_iterations):
            try:
                completion = client.chat.completions.create(
                    model=CHAT_MODEL_ENDPOINT,
                    messages=messages,
                    tools=TOOLS,
                    stream=True,
                )
            except Exception as e:
                logger.exception("[chat] falha no completion")
                yield f"data: {json.dumps({'type':'error','message':str(e)}, ensure_ascii=False)}\n\n"
                return

            accumulated_text = ""
            tool_calls_acc: dict[int, dict] = {}
            finish_reason = None

            for chunk in completion:
                if not chunk.choices:
                    continue
                choice = chunk.choices[0]
                delta = choice.delta
                if choice.finish_reason:
                    finish_reason = choice.finish_reason

                if delta.content:
                    accumulated_text += delta.content
                    yield f"data: {json.dumps({'type':'token','content':delta.content}, ensure_ascii=False)}\n\n"

                if delta.tool_calls:
                    for tc_delta in delta.tool_calls:
                        idx = tc_delta.index
                        if idx not in tool_calls_acc:
                            tool_calls_acc[idx] = {"id": "", "name": "", "args": ""}
                        if tc_delta.id:
                            tool_calls_acc[idx]["id"] = tc_delta.id
                        if tc_delta.function:
                            if tc_delta.function.name:
                                tool_calls_acc[idx]["name"] += tc_delta.function.name
                            if tc_delta.function.arguments:
                                tool_calls_acc[idx]["args"] += tc_delta.function.arguments

            # Sem tool calls → terminou
            if not tool_calls_acc:
                break

            # Empacota assistant message com tool_calls
            tool_calls_list = []
            for idx in sorted(tool_calls_acc.keys()):
                tc = tool_calls_acc[idx]
                tool_calls_list.append({
                    "id": tc["id"] or f"call_{idx}",
                    "type": "function",
                    "function": {"name": tc["name"], "arguments": tc["args"] or "{}"},
                })
            messages.append({
                "role": "assistant",
                "content": accumulated_text or None,
                "tool_calls": tool_calls_list,
            })

            # Executa cada tool, emite ao frontend, e injeta o result no histórico
            for idx in sorted(tool_calls_acc.keys()):
                tc = tool_calls_acc[idx]
                try:
                    args = json.loads(tc["args"] or "{}")
                except json.JSONDecodeError:
                    args = {}

                if tc["name"] == "propose_correction":
                    event = {"type": "tool_call", "name": "propose_correction", "args": args}
                    yield f"data: {json.dumps(event, ensure_ascii=False)}\n\n"

                result = _execute_tool(tc["name"], args, req.context_snapshot)
                messages.append({
                    "role": "tool",
                    "tool_call_id": tc["id"] or f"call_{idx}",
                    "content": result,
                })
            # próxima iteração — LLM responde com base nos tool results

        else:
            logger.warning("[chat] max_iterations atingido sem resposta final")

        yield f"data: {json.dumps({'type':'done'})}\n\n"

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",  # desabilita buffering em proxies
        },
    )
