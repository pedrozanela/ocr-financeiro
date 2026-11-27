"""Compara pós-processamento antigo x corrigido da DRE sobre a MESMA resposta do LLM,
usando como gabarito a planilha revisada pelos analistas da TechFin (correções aplicadas).

Uso: python eval_dre_fix.py <parquet_dir> <xlsx> <agent_old.py> <agent_new.py> <model_dir> <out.json>
"""
import importlib.util
import json
import re
import sys
import types
from concurrent.futures import ThreadPoolExecutor, as_completed

import openpyxl
import pyarrow.parquet as pq
import glob

PARQUET_DIR, XLSX, AGENT_OLD, AGENT_NEW, MODEL_DIR, OUT = sys.argv[1:7]

FIELDS = {
    "Total Deduções": "dre.total_deducoes",
    "Receita Operacional Líquida": "dre.receita_operacional_liquida",
    "Lucro Bruto": "dre.lucro_bruto",
    "Total Despesas Operacionais": "dre.total_despesas_operacionais",
    "Lucro Operacional (EBIT)": "dre.lucro_operacional",
    "Lucro Líquido": "dre.lucro_liquido",
}


def load_module(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


old_mod = load_module(AGENT_OLD, "agent_old")
new_mod = load_module(AGENT_NEW, "agent_new")
CTX = types.SimpleNamespace(artifacts={
    "output_schema": f"{MODEL_DIR}/output_schema.json",
    "depara": f"{MODEL_DIR}/depara.json",
    "regras_classificacao": f"{MODEL_DIR}/regras_classificacao.json",
    "few_shot_examples": f"{MODEL_DIR}/few_shot_examples.json",
})


# ── gabarito: planilha + correções ───────────────────────────────────────────
wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
rows = list(wb["Dados Financeiros"].iter_rows(values_only=True))
hdr = rows[0]
col = {h: i for i, h in enumerate(hdr) if h}
truth = []  # dicts: doc, te, per, values{label: v}
for r in rows[1:]:
    if not r or not r[0]:
        continue
    truth.append({"doc": r[0], "te": (r[1] or "").upper(), "per": str(r[2] or "")[:10],
                  "values": {lab: r[col[lab]] for lab in FIELDS if lab in col}})

corr_applied = 0
for r in list(wb["Correções"].iter_rows(values_only=True))[1:]:
    if not r or not r[0] or r[1] not in FIELDS:
        continue
    raw_doc, label, _, correto = str(r[0]).strip(), r[1], r[2], r[3]
    m = re.match(r"^(.*?\.pdf)\s*(.*)$", raw_doc, re.I)
    base, suffix = (m.group(1), m.group(2)) if m else (raw_doc, "")
    tokens = re.findall(r"CONSOLIDADO|CONTROLADORA|INDIVIDUAL|\d{2}/\d{4}|\d{4}", suffix.upper())
    for t in truth:
        if t["doc"] != base:
            continue
        ok = True
        for tok in tokens:
            if tok in ("CONSOLIDADO", "CONTROLADORA", "INDIVIDUAL"):
                ok &= t["te"] == tok
            elif "/" in tok:
                mm, yy = tok.split("/")
                ok &= t["per"].startswith(f"{yy}-{mm}")
            else:
                ok &= t["per"].startswith(tok)
        if ok:
            try:
                t["values"][label] = float(correto)
                corr_applied += 1
            except (TypeError, ValueError):
                pass


# ── LLM: uma chamada, replay para os dois pós-processamentos ────────────────
class Replay:
    def __init__(self, response):
        self._r = response
        self.chat = types.SimpleNamespace(completions=types.SimpleNamespace(create=lambda **kw: self._r))


def run_doc(name, text):
    new_agent = new_mod.TechFinExtractorAgent(); new_agent.load_context(CTX)
    old_agent = old_mod.TechFinExtractorAgent(); old_agent.load_context(CTX)
    real = new_agent._get_client()
    box = {}

    class Rec:
        def __init__(self):
            def create(**kw):
                box["r"] = real.chat.completions.create(**kw)
                return box["r"]
            self.chat = types.SimpleNamespace(completions=types.SimpleNamespace(create=create))

    new_agent._get_client = lambda: Rec()
    res_new = new_agent.predict(CTX, {"text": text})
    old_agent._get_client = lambda: Replay(box["r"])
    res_old = old_agent.predict(CTX, {"text": text})
    return name, res_old, res_new


def as_records(res):
    out = []
    for item in res if isinstance(res, list) else [res]:
        d = json.loads(item) if isinstance(item, str) else item
        if isinstance(d, dict) and "output" in d:
            d = json.loads(d["output"]) if isinstance(d["output"], str) else d["output"]
        out.extend(d if isinstance(d, list) else [d])
    return [r for r in out if isinstance(r, dict) and not r.get("error")]


def get(rec, path):
    obj = rec
    for p in path.split("."):
        obj = obj.get(p) if isinstance(obj, dict) else None
    return obj


def llm_raw(rec, path):
    for p in rec.get("_postprocessed", []) or []:
        if p.get("campo") == path:
            return p.get("original")
    return get(rec, path)


docs = {}
for f in glob.glob(f"{PARQUET_DIR}/*.parquet"):
    t = pq.read_table(f).to_pydict()
    docs.update(dict(zip(t["document_name"], t["document_text"])))

results = {}
with ThreadPoolExecutor(max_workers=5) as ex:
    futs = {ex.submit(run_doc, n, t): n for n, t in docs.items()}
    for fu in as_completed(futs):
        n = futs[fu]
        try:
            _, ro, rn = fu.result()
            results[n] = {"old": as_records(ro), "new": as_records(rn)}
            print(f"ok   {n}", flush=True)
        except Exception as e:
            results[n] = {"error": str(e)[:300]}
            print(f"ERRO {n}: {str(e)[:200]}", flush=True)


def close(a, b):
    if a is None or b is None:
        return False
    a, b = abs(float(a)), abs(float(b))
    return abs(a - b) <= max(1.0, 0.005 * b)


score = {"raw": 0, "old": 0, "new": 0}
n_cmp, matched, diffs = 0, 0, []
for t in truth:
    res = results.get(t["doc"]) or {}
    if "new" not in res:
        continue
    def pick(recs):
        same = [r for r in recs if str(get(r, "identificacao.periodo") or "")[:10] == t["per"]]
        exact = [r for r in same if (r.get("tipo_entidade") or "").upper() == t["te"]]
        return (exact or (same if len(same) == 1 else [None]))[0]
    rn, ro = pick(res["new"]), pick(res["old"])
    if not rn or not ro:
        continue
    matched += 1
    for lab, path in FIELDS.items():
        tv = t["values"].get(lab)
        if not isinstance(tv, (int, float)) or abs(tv) < 1:
            continue
        n_cmp += 1
        vals = {"raw": llm_raw(rn, path), "old": get(ro, path), "new": get(rn, path)}
        for k, v in vals.items():
            score[k] += close(v, tv)
        if not close(vals["new"], tv) or not close(vals["old"], tv):
            diffs.append({"doc": t["doc"][:45], "per": t["per"], "campo": lab, "gabarito": tv, **vals})

summary = {"docs": len(docs), "docs_ok": sum(1 for r in results.values() if "new" in r),
           "registros_casados": matched, "comparacoes": n_cmp, "correcoes_aplicadas": corr_applied,
           "acerto": {k: f"{v}/{n_cmp} ({v / max(n_cmp, 1):.0%})" for k, v in score.items()}}
json.dump({"summary": summary, "diffs": diffs, "results": results}, open(OUT, "w"), ensure_ascii=False, default=str)
print(json.dumps(summary, ensure_ascii=False, indent=1))
