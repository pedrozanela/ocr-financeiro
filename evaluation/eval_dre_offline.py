"""Reaplica o pós-processamento atual sobre a saída do LLM reconstruída (revertendo
_postprocessed) e compara com o gabarito dos analistas. Sem chamadas ao LLM.

Uso: python eval_offline.py <eval.json> <agent.py> <model_dir> <xlsx>
"""
import copy
import importlib.util
import json
import sys
import types

EVAL, AGENT, MODEL_DIR, XLSX = sys.argv[1:5]
sys.argv = [sys.argv[0], "", XLSX, AGENT, AGENT, MODEL_DIR, "/dev/null"]  # p/ reaproveitar o gabarito

spec = importlib.util.spec_from_file_location("agent_cur", AGENT)
mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
agent = mod.TechFinExtractorAgent()
agent.load_context(types.SimpleNamespace(artifacts={
    "output_schema": f"{MODEL_DIR}/output_schema.json", "depara": f"{MODEL_DIR}/depara.json",
    "regras_classificacao": f"{MODEL_DIR}/regras_classificacao.json",
    "few_shot_examples": f"{MODEL_DIR}/few_shot_examples.json"}))

# gabarito: mesmo código do eval_dre_fix (sem a parte de LLM)
src = open(__import__("os").path.join(__import__("os").path.dirname(__file__), "eval_dre_postprocess.py")).read()
gab_code = src[src.index("# ── gabarito"):src.index("# ── LLM:")]
ns = {"__name__": "gab"}
exec("import re, openpyxl\nXLSX=%r\n" % XLSX + src[src.index("FIELDS = {"):src.index("def load_module")] + gab_code, ns)
truth, FIELDS = ns["truth"], ns["FIELDS"]


def revert(rec):
    r = copy.deepcopy(rec)
    for p in reversed(r.pop("_postprocessed", []) or []):
        if "original" not in p:
            continue
        obj = r
        parts = p["campo"].split(".")
        for k in parts[:-1]:
            obj = obj.setdefault(k, {})
        obj[parts[-1]] = p["original"]
    return r


def pipeline(r):
    for step in (agent._postprocess_afac_in_pl, agent._postprocess_reclassify, agent._postprocess_anti_duplicacao,
                 agent._postprocess_outros, agent._postprocess_cascata_dre, agent._postprocess_validate_fontes):
        r = step(r)
    return r


def get(rec, path):
    obj = rec
    for p in path.split("."):
        obj = obj.get(p) if isinstance(obj, dict) else None
    return obj


def close(a, b):
    if a is None or b is None:
        return False
    return abs(abs(float(a)) - abs(float(b))) <= max(1.0, 0.005 * abs(float(b)))


results = json.load(open(EVAL))["results"]
score = {"raw": 0, "v2": 0, "fix": 0}
n, regress, avisos = 0, [], 0
for t in truth:
    res = results.get(t["doc"]) or {}
    if "new" not in res:
        continue
    same = [r for r in res["new"] if str(get(r, "identificacao.periodo") or "")[:10] == t["per"]]
    exact = [r for r in same if (r.get("tipo_entidade") or "").upper() == t["te"]]
    rec = (exact or (same if len(same) == 1 else [None]))[0]
    if not rec:
        continue
    raw = revert(rec)
    fixed = pipeline(copy.deepcopy(raw))
    avisos += sum(1 for p in fixed.get("_postprocessed", []) if p.get("tipo") == "aviso_fonte_inconsistente"
                  and "Regra 23" in p.get("motivo", ""))
    for lab, path in FIELDS.items():
        tv = t["values"].get(lab)
        if not isinstance(tv, (int, float)) or abs(tv) < 1:
            continue
        n += 1
        vals = {"raw": get(raw, path), "v2": get(rec, path), "fix": get(fixed, path)}
        for k, v in vals.items():
            score[k] += close(v, tv)
        if close(vals["v2"], tv) and not close(vals["fix"], tv):
            regress.append((t["doc"][:40], t["per"], lab, tv, vals))
print(json.dumps({"comparacoes": n, "acerto": {k: f"{v}/{n} ({v / max(n, 1):.0%})" for k, v in score.items()},
                  "avisos_total_mantido": avisos, "regressoes_vs_v2": len(regress)}, ensure_ascii=False, indent=1))
for r in regress[:8]:
    print("REGRESSÃO", r)
