"""Monta o serialized_space do Genie Agent "Carteira de Crédito — Balanços".

Uso:
    python genie/build_genie_carteira.py <catalog> <schema> > /tmp/genie_carteira.json

Fontes: Metric View mv_indicadores_financeiros (carteira) + correcoes_analistas e
acuracia_campos_poc (qualidade do OCR). A view gold_demonstracoes fica de fora de
propósito: é a base da Metric View (expor as duas faz o Genie reagregar linhas).
"""
import hashlib
import json
import sys

CAT, SCH = sys.argv[1], sys.argv[2]
MV = f"{CAT}.{SCH}.mv_indicadores_financeiros"
CORR = f"{CAT}.{SCH}.correcoes_analistas"
ACC = f"{CAT}.{SCH}.acuracia_campos_poc"


def hid(key: str) -> str:
    """ID estável (32 hex) — reexecutar o script não muda os IDs."""
    return hashlib.md5(key.encode()).hexdigest()


DESCRIPTION = (
    "Responde perguntas dos analistas e da liderança de crédito da TechFin sobre as "
    "demonstrações financeiras extraídas pelo OCR Financeiro: indicadores das empresas "
    "(liquidez, endividamento, alavancagem, margens, ROE), evolução entre exercícios e "
    "qualidade da extração (quais campos o modelo mais erra, segundo a revisão dos analistas)."
)

TEXT_INSTRUCTIONS = [
    "## PURPOSE",
    "- Analistas e liderança de crédito da TechFin. Perguntas sobre as empresas analisadas (carteira) e sobre a qualidade do OCR.",
    "",
    "## DISAMBIGUATION",
    "- Indicadores ou valores de balanço/DRE sem data informada (\"atual\", \"último exercício\"): use `Último exercício anual` = true. Contagens de empresas na base não levam esse filtro.",
    "- Compare DRE (receita, lucro, margens, ROE) só entre períodos com o mesmo `Tipo de período`; nunca compare anual com parcial.",
    "- Perguntas sobre erros, acurácia ou correções do modelo usam correcoes_analistas e acuracia_campos_poc, não a Metric View.",
    "",
    "## DATA QUALITY NOTES",
    "- Os indicadores vêm da extração automática, antes da revisão humana: são indicativos para triagem.",
    "- A qualidade do OCR vem da revisão da POC (mar/2026, 25 balanços), feita sobre uma versão anterior do modelo.",
    "",
    "## Instructions you must follow when providing summaries",
    "- Valores em R$ no formato brasileiro (ex.: R$ 1,2 mi); índices com 2 casas; percentuais com 1 casa.",
    "- Sempre informe a data-base usada.",
]

COLUMN_CONFIGS = {
    MV: [
        {"column_name": "Empresa", "enable_format_assistance": True, "enable_entity_matching": True},
        {"column_name": "Tipo de entidade", "enable_format_assistance": True, "enable_entity_matching": True},
        {"column_name": "Tipo de período", "enable_format_assistance": True, "enable_entity_matching": True},
        {"column_name": "Documento", "exclude": True},
    ],
    CORR: [
        {"column_name": "campo", "description": ["Campo do plano de contas Supplier que o analista corrigiu."],
         "synonyms": ["conta", "linha", "item"], "enable_format_assistance": True, "enable_entity_matching": True},
        {"column_name": "grupo", "description": ["Grupo do demonstrativo (Ativo Circulante, Passivo Circulante, DRE etc.)."],
         "enable_format_assistance": True, "enable_entity_matching": True},
        {"column_name": "demonstrativo", "description": ["Balanço Patrimonial ou DRE."],
         "enable_format_assistance": True, "enable_entity_matching": True},
        {"column_name": "documento", "description": ["PDF revisado."]},
        {"column_name": "recorte", "description": ["Período/entidade do documento a que a correção se refere, quando o analista informou."]},
        {"column_name": "valor_extraido", "description": ["Valor que o modelo extraiu, na escala do documento."]},
        {"column_name": "valor_correto", "description": ["Valor correto segundo o analista, na escala do documento."]},
        {"column_name": "diferenca", "description": ["valor_correto − valor_extraido."]},
        {"column_name": "alterou_valor", "description": ["false quando o analista só comentou a classificação sem mudar o valor."]},
        {"column_name": "comentario", "description": ["Explicação do analista para a correção."]},
        {"column_name": "campo_planilha", "exclude": True},
        {"column_name": "origem", "exclude": True},
    ],
    ACC: [
        {"column_name": "campo", "description": ["Campo do plano de contas Supplier."], "synonyms": ["conta", "linha"],
         "enable_format_assistance": True, "enable_entity_matching": True},
        {"column_name": "grupo", "enable_format_assistance": True, "enable_entity_matching": True},
        {"column_name": "demonstrativo", "enable_format_assistance": True, "enable_entity_matching": True},
        {"column_name": "registros_revisados", "description": ["Registros (empresa × exercício × entidade) revisados: 42 para todos os campos."]},
        {"column_name": "correcoes", "description": ["Quantas vezes o campo foi corrigido (só correções que mudaram o valor)."]},
        {"column_name": "taxa_acerto", "description": ["1 − correcoes / registros_revisados (0 a 1)."], "synonyms": ["acurácia", "taxa de acerto"]},
        {"column_name": "origem", "exclude": True},
    ],
}

SAMPLE_QUESTIONS = [
    "Quais empresas estão com liquidez corrente abaixo de 1?",
    "Quais são as empresas mais endividadas da carteira?",
    "Como evoluiu a receita líquida das empresas entre 2023 e 2024?",
    "Em quais campos o OCR mais erra?",
    "Qual o ROE e a margem líquida de cada empresa no último exercício?",
]

# Um exemplo por formato de consulta (não repetem as perguntas do benchmark)
EXAMPLES = [
    ("Empresas com endividamento geral acima de 50% no último exercício anual",
     f"""SELECT `Empresa`, `Data-base`, MEASURE(`Endividamento geral`) AS endividamento_geral,
       MEASURE(`Passivo exigível`) AS passivo_exigivel, MEASURE(`Ativo total`) AS ativo_total
FROM {MV}
WHERE `Último exercício anual` = true
GROUP BY ALL
HAVING MEASURE(`Endividamento geral`) > 0.5
ORDER BY endividamento_geral DESC""",
     "Filtro sobre índice: dimensão no WHERE, medida no HAVING."),
    ("Variação do lucro líquido de cada empresa entre 2023 e 2024 (exercícios anuais)",
     f"""WITH anual AS (
  SELECT `Empresa`, `Ano`, MEASURE(`Lucro líquido`) AS lucro_liquido
  FROM {MV}
  WHERE `Tipo de período` = 'Anual' AND `Ano` IN (2023, 2024)
  GROUP BY ALL
)
SELECT a.`Empresa`, a.lucro_liquido AS lucro_2023, b.lucro_liquido AS lucro_2024,
       (b.lucro_liquido - a.lucro_liquido) / NULLIF(ABS(a.lucro_liquido), 0) AS variacao
FROM anual a JOIN anual b ON a.`Empresa` = b.`Empresa` AND a.`Ano` = 2023 AND b.`Ano` = 2024
ORDER BY variacao""",
     "Comparação entre exercícios: agregue no CTE, depois junte ano contra ano."),
    ("Indicadores consolidados da carteira por ano (só exercícios anuais)",
     f"""SELECT `Ano`, MEASURE(`Empresas`) AS empresas, MEASURE(`Receita líquida`) AS receita_liquida,
       MEASURE(`Margem bruta`) AS margem_bruta, MEASURE(`Liquidez corrente`) AS liquidez_corrente
FROM {MV}
WHERE `Tipo de período` = 'Anual'
GROUP BY ALL
ORDER BY `Ano`""",
     "Agregado da carteira: índices são soma/soma (já governados na Metric View)."),
    ("Correções por grupo do Balanço Patrimonial",
     f"""SELECT grupo, COUNT(*) AS correcoes, ROUND(AVG(ABS(diferenca)), 2) AS diferenca_media
FROM {CORR}
WHERE alterou_valor = true AND demonstrativo = 'Balanço Patrimonial'
GROUP BY grupo
ORDER BY correcoes DESC""",
     "Qualidade do OCR: conte só correções que mudaram o valor."),
]

BENCHMARKS = [
    ("Quantas empresas estão na base?",
     f"SELECT MEASURE(`Empresas`) AS empresas FROM {MV}"),
    ("Quais empresas têm liquidez corrente abaixo de 1 no último exercício anual?",
     f"""SELECT `Empresa`, `Data-base`, MEASURE(`Liquidez corrente`) AS liquidez_corrente
FROM {MV} WHERE `Último exercício anual` = true
GROUP BY ALL HAVING MEASURE(`Liquidez corrente`) < 1 ORDER BY liquidez_corrente"""),
    ("Quais as 5 empresas com maior endividamento geral no último exercício anual?",
     f"""SELECT `Empresa`, MEASURE(`Endividamento geral`) AS endividamento_geral
FROM {MV} WHERE `Último exercício anual` = true
GROUP BY ALL ORDER BY endividamento_geral DESC LIMIT 5"""),
    ("Quais empresas tiveram queda de receita líquida de 2023 para 2024?",
     f"""WITH a AS (SELECT `Empresa`, `Ano`, MEASURE(`Receita líquida`) AS receita FROM {MV}
  WHERE `Tipo de período` = 'Anual' AND `Ano` IN (2023, 2024) GROUP BY ALL)
SELECT x.`Empresa`, x.receita AS receita_2023, y.receita AS receita_2024
FROM a x JOIN a y ON x.`Empresa` = y.`Empresa` AND x.`Ano` = 2023 AND y.`Ano` = 2024
WHERE y.receita < x.receita ORDER BY (y.receita - x.receita) / x.receita"""),
    ("Qual a margem líquida de cada empresa no último exercício anual?",
     f"""SELECT `Empresa`, MEASURE(`Margem líquida`) AS margem_liquida
FROM {MV} WHERE `Último exercício anual` = true GROUP BY ALL ORDER BY margem_liquida DESC"""),
    ("Quais empresas têm patrimônio líquido negativo no último exercício anual?",
     f"""SELECT `Empresa`, MEASURE(`Patrimônio líquido`) AS patrimonio_liquido
FROM {MV} WHERE `Último exercício anual` = true
GROUP BY ALL HAVING MEASURE(`Patrimônio líquido`) < 0"""),
    ("Quais os 5 campos que os analistas mais corrigiram?",
     f"""SELECT campo, correcoes FROM {ACC} ORDER BY correcoes DESC, campo LIMIT 5"""),
    ("Qual a taxa de acerto geral do OCR na revisão dos analistas?",
     f"SELECT 1 - SUM(correcoes) / SUM(registros_revisados) AS taxa_acerto_geral FROM {ACC}"),
    ("Quantas correções houve no Balanço Patrimonial e quantas na DRE?",
     f"""SELECT demonstrativo, COUNT(*) AS correcoes FROM {CORR}
WHERE alterou_valor = true GROUP BY demonstrativo ORDER BY correcoes DESC"""),
    ("Qual a taxa de acerto dos campos da DRE?",
     f"""SELECT campo, taxa_acerto FROM {ACC} WHERE demonstrativo = 'DRE' ORDER BY taxa_acerto, campo"""),
]


def lines(sql: str) -> list[str]:
    return [l + "\n" for l in sql.strip().splitlines()]


space = {
    "version": 2,
    "config": {"sample_questions": sorted(
        [{"id": hid("sq:" + q), "question": [q]} for q in SAMPLE_QUESTIONS], key=lambda x: x["id"])},
    "data_sources": {
        "metric_views": [{"identifier": MV, "column_configs": sorted(COLUMN_CONFIGS[MV], key=lambda c: c["column_name"])}],
        "tables": sorted([{"identifier": t, "column_configs": sorted(COLUMN_CONFIGS[t], key=lambda c: c["column_name"])}
                          for t in (ACC, CORR)], key=lambda x: x["identifier"]),
    },
    "instructions": {
        "text_instructions": [{"id": hid("ti:main"), "content": [l + "\n" for l in TEXT_INSTRUCTIONS]}],
        "example_question_sqls": sorted(
            [{"id": hid("ex:" + q), "question": [q], "sql": lines(s), "usage_guidance": [g]} for q, s, g in EXAMPLES],
            key=lambda x: x["id"]),
    },
    "benchmarks": {"questions": sorted(
        [{"id": hid("bm:" + q), "question": [q], "answer": [{"format": "SQL", "content": lines(s)}]} for q, s in BENCHMARKS],
        key=lambda x: x["id"])},
}

if "--sqls" in sys.argv:  # imprime as SQLs (exemplos + benchmark) para validação
    for q, s, *_ in EXAMPLES + BENCHMARKS:
        print(json.dumps({"q": q, "sql": s}, ensure_ascii=False))
else:
    print(json.dumps({"description": DESCRIPTION, "serialized_space": space}, ensure_ascii=False))
