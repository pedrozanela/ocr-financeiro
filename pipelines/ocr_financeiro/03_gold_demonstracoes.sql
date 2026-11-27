-- =============================================================================
-- Gold — gold_demonstracoes (materialized view do pipeline Lakeflow)
-- Uma linha por empresa x data-base x tipo de entidade, valores em REAIS (escala do
-- balanço normalizada). Fonte da Metric View mv_indicadores_financeiros e do Genie.
-- Sinais seguem o documento (Regra 22): custos e despesas costumam vir negativos.
-- =============================================================================
CREATE OR REFRESH MATERIALIZED VIEW gold_demonstracoes (
  CONSTRAINT balanco_fecha EXPECT (
    ativo_total IS NULL OR passivo_total IS NULL
    OR abs(ativo_total - passivo_total) <= greatest(1, 0.01 * abs(ativo_total))
  )
)
COMMENT 'Demonstrações financeiras (Balanço Patrimonial + DRE) extraídas pelo OCR Financeiro, uma linha por empresa x data-base x tipo de entidade, valores em reais. Fonte: última extração do pipeline (antes da revisão humana).'
AS
WITH ultima AS (
  -- extração mais recente de cada demonstração (um PDF reenviado gera nova extração)
  SELECT * FROM (
    SELECT *, row_number() OVER (
      PARTITION BY document_name, tipo_entidade, periodo ORDER BY extraido_em DESC) AS rn
    FROM silver_resultados
  ) WHERE rn = 1
),
base AS (
  SELECT
    r.document_name,
    r.extracted_json AS j,
    r.modelo_endpoint AS modelo_versao,
    r.extraido_em AS processado_em,
    CASE coalesce(r.escala_valores, '')
      WHEN 'MILHARES' THEN 1000D
      WHEN 'MILHOES'  THEN 1000000D
      ELSE 1D
    END AS fator
  FROM ultima r
),
valores AS (
  SELECT
    document_name                                                        AS documento,
    trim(j:razao_social::string)                                         AS empresa,
    nullif(regexp_replace(j:cnpj::string, '[^0-9]', ''), '')             AS cnpj,
    upper(j:tipo_entidade::string)                                       AS tipo_entidade,
    try_to_date(left(j:identificacao.periodo::string, 10))               AS data_base,
    try_cast(j:identificacao.numeroMeses::string AS INT)                 AS meses,
    upper(j:identificacao.escala_valores::string)                        AS escala_original,
    modelo_versao,
    processado_em,
    -- Balanço Patrimonial (R$)
    try_cast(j:ativo_circulante.disponibilidades::string AS DOUBLE) * fator                 AS disponibilidades,
    try_cast(j:ativo_circulante.titulos_a_receber::string AS DOUBLE) * fator                AS contas_a_receber_cp,
    try_cast(j:ativo_circulante.estoques::string AS DOUBLE) * fator                         AS estoques,
    try_cast(j:ativo_circulante.total_ativo_circulante::string AS DOUBLE) * fator           AS ativo_circulante,
    try_cast(j:ativo_nao_circulante.total_ativo_nao_circulante::string AS DOUBLE) * fator   AS ativo_nao_circulante,
    try_cast(j:ativo_permanente.imobilizado::string AS DOUBLE) * fator                      AS imobilizado,
    try_cast(j:ativo_permanente.total_ativo_permanente::string AS DOUBLE) * fator           AS ativo_permanente,
    try_cast(j:ativo_total::string AS DOUBLE) * fator                                       AS ativo_total,
    try_cast(j:passivo_circulante.fornecedores::string AS DOUBLE) * fator                   AS fornecedores_cp,
    try_cast(j:passivo_circulante.financiamentos_com_instituicoes_de_credito::string AS DOUBLE) * fator     AS emprestimos_cp,
    try_cast(j:passivo_circulante.total_passivo_circulante::string AS DOUBLE) * fator       AS passivo_circulante,
    try_cast(j:passivo_nao_circulante.financiamentos_com_instituicoes_de_credito::string AS DOUBLE) * fator AS emprestimos_lp,
    try_cast(j:passivo_nao_circulante.total_passivo_nao_circulante::string AS DOUBLE) * fator AS passivo_nao_circulante,
    try_cast(j:patrimonio_liquido.capital_social::string AS DOUBLE) * fator                 AS capital_social,
    try_cast(j:patrimonio_liquido.total_patrimonio_liquido::string AS DOUBLE) * fator       AS patrimonio_liquido,
    try_cast(j:passivo_total::string AS DOUBLE) * fator                                     AS passivo_total,
    -- DRE (R$)
    try_cast(j:dre.receita_operacional_bruta::string AS DOUBLE) * fator                     AS receita_bruta,
    try_cast(j:dre.total_deducoes::string AS DOUBLE) * fator                                AS deducoes,
    try_cast(j:dre.receita_operacional_liquida::string AS DOUBLE) * fator                   AS receita_liquida,
    try_cast(j:dre.total_custo::string AS DOUBLE) * fator                                   AS custo,
    try_cast(j:dre.lucro_bruto::string AS DOUBLE) * fator                                   AS lucro_bruto,
    try_cast(j:dre.total_despesas_operacionais::string AS DOUBLE) * fator                   AS despesas_operacionais,
    try_cast(j:dre.lucro_operacional::string AS DOUBLE) * fator                             AS ebit,
    try_cast(j:dre.despesas_financeiras::string AS DOUBLE) * fator                          AS despesas_financeiras,
    try_cast(j:dre.total_receitas_financeiras::string AS DOUBLE) * fator                    AS receitas_financeiras,
    try_cast(j:dre.lucro_antes_imposto_de_renda::string AS DOUBLE) * fator                  AS lucro_antes_ir,
    (coalesce(try_cast(j:dre.provisao_imposto_de_renda::string AS DOUBLE), 0)
     + coalesce(try_cast(j:dre.csll::string AS DOUBLE), 0)) * fator                         AS ir_csll,
    try_cast(j:dre.lucro_liquido::string AS DOUBLE) * fator                                 AS lucro_liquido
  FROM base
),
validos AS (
  -- descarta extrações que não são demonstrações (ex.: nota fiscal) ou sem data-base
  SELECT *,
    coalesce(cnpj, upper(empresa))                                       AS empresa_id
  FROM valores
  WHERE data_base IS NOT NULL
    AND (coalesce(ativo_total, 0) <> 0 OR coalesce(receita_liquida, 0) <> 0)
)
SELECT
  *,
  year(data_base)                                                        AS ano,
  CASE WHEN meses = 12 THEN 'Anual' ELSE concat('Parcial (', coalesce(meses, 0), ' meses)') END AS tipo_periodo,
  coalesce(passivo_circulante, 0) + coalesce(passivo_nao_circulante, 0)  AS passivo_exigivel,
  coalesce(emprestimos_cp, 0) + coalesce(emprestimos_lp, 0)              AS divida_bancaria,
  -- visão principal: consolidado quando existir, senão individual/controladora
  row_number() OVER (
    PARTITION BY empresa_id, data_base
    ORDER BY CASE tipo_entidade WHEN 'CONSOLIDADO' THEN 0 WHEN 'INDIVIDUAL' THEN 1 ELSE 2 END
  ) = 1                                                                  AS visao_principal,
  -- último exercício ANUAL da empresa (comparável entre empresas)
  dense_rank() OVER (
    PARTITION BY empresa_id
    ORDER BY CASE WHEN meses = 12 THEN data_base END DESC NULLS LAST
  ) = 1 AND meses = 12                                                   AS ultimo_exercicio_anual,
  -- balanço mais recente (pode ser parcial, ex.: balancete trimestral)
  dense_rank() OVER (PARTITION BY empresa_id ORDER BY data_base DESC) = 1 AS ultimo_balanco
FROM validos
