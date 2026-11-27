-- =============================================================================
-- mv_indicadores_financeiros — indicadores de análise de balanço (carteira de
-- crédito) sobre gold_demonstracoes. Definições aprovadas em 27/nov/2026:
--   Liquidez corrente = AC / PC          Liquidez seca = (AC − estoques) / PC
--   Endividamento geral = (PC + PNC) / AT    Alavancagem = (PC + PNC) / PL
--   Margem bruta = LB / RL   Margem líquida = LL / RL   ROE = LL / PL
-- Uso: substituir ${catalog}/${schema} e executar num SQL warehouse (DBR 17.3+).
-- =============================================================================
CREATE OR REPLACE VIEW ${catalog}.${schema}.mv_indicadores_financeiros
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
source: ${catalog}.${schema}.gold_demonstracoes
comment: "Indicadores de análise de balanço das empresas analisadas pela TechFin (crédito B2B), calculados a partir das demonstrações extraídas pelo OCR Financeiro. Valores em reais. Uma empresa por data-base: usa o consolidado quando existe, senão o individual. Na carteira, índices são agregados (soma/soma), não média dos índices de cada empresa."
filter: visao_principal = true
dimensions:
  - name: Empresa
    expr: empresa
    comment: Razão social da empresa analisada.
    synonyms: [razão social, cliente, companhia, tomador]
  - name: CNPJ
    expr: cnpj
    comment: CNPJ só com dígitos; nulo quando o documento não informa.
  - name: Data-base
    expr: data_base
    comment: Data de referência do balanço (fim do exercício ou do período parcial).
    synonyms: [data do balanço, período, data de referência]
  - name: Ano
    expr: ano
    comment: Ano da data-base.
    synonyms: [exercício, ano fiscal]
  - name: Tipo de período
    expr: tipo_periodo
    comment: "'Anual' (12 meses) ou 'Parcial (N meses)', ex.: balancete trimestral. Compare DRE só entre períodos de mesma duração."
  - name: Meses
    expr: meses
    comment: Número de meses cobertos pela DRE.
  - name: Tipo de entidade
    expr: tipo_entidade
    comment: CONSOLIDADO, INDIVIDUAL ou CONTROLADORA (visão escolhida para a empresa nessa data-base).
  - name: Último exercício anual
    expr: ultimo_exercicio_anual
    comment: true no último balanço anual (12 meses) de cada empresa — use para comparar empresas.
    synonyms: [último ano, exercício mais recente, último balanço anual]
  - name: Balanço mais recente
    expr: ultimo_balanco
    comment: true no balanço mais recente da empresa, mesmo que parcial.
  - name: Documento
    expr: documento
    comment: Nome do PDF de origem.
measures:
  - name: Empresas
    expr: COUNT(DISTINCT empresa_id)
    comment: Número de empresas distintas.
    synonyms: [quantidade de empresas, número de clientes]
  - name: Ativo circulante
    expr: SUM(ativo_circulante)
    comment: Total do ativo circulante (R$).
    synonyms: [AC]
  - name: Estoques
    expr: SUM(estoques)
    comment: Estoques do ativo circulante (R$).
  - name: Disponibilidades
    expr: SUM(disponibilidades)
    comment: Caixa e equivalentes (R$).
    synonyms: [caixa]
  - name: Ativo total
    expr: SUM(ativo_total)
    comment: Ativo total (R$).
    synonyms: [AT, ativos]
  - name: Passivo circulante
    expr: SUM(passivo_circulante)
    comment: Total do passivo circulante (R$).
    synonyms: [PC]
  - name: Passivo não circulante
    expr: SUM(passivo_nao_circulante)
    comment: Total do passivo não circulante (R$).
    synonyms: [PNC, exigível a longo prazo]
  - name: Passivo exigível
    expr: SUM(passivo_exigivel)
    comment: Passivo circulante + passivo não circulante (R$), ou seja, capital de terceiros.
    synonyms: [capital de terceiros, dívida total, passivo total exigível]
  - name: Dívida bancária
    expr: SUM(divida_bancaria)
    comment: Empréstimos e financiamentos com instituições de crédito, curto + longo prazo (R$).
    synonyms: [empréstimos e financiamentos, endividamento bancário]
  - name: Patrimônio líquido
    expr: SUM(patrimonio_liquido)
    comment: Patrimônio líquido (R$). Negativo indica passivo a descoberto.
    synonyms: [PL, capital próprio]
  - name: Receita líquida
    expr: SUM(receita_liquida)
    comment: Receita operacional líquida (R$) do período da DRE.
    synonyms: [faturamento líquido, receita operacional líquida, ROL, vendas líquidas]
  - name: Lucro bruto
    expr: SUM(lucro_bruto)
    comment: Lucro bruto (R$).
  - name: EBIT
    expr: SUM(ebit)
    comment: Lucro operacional (R$).
    synonyms: [lucro operacional, resultado operacional]
  - name: Lucro líquido
    expr: SUM(lucro_liquido)
    comment: Lucro (ou prejuízo, se negativo) líquido do período (R$).
    synonyms: [resultado líquido, lucro do exercício, prejuízo]
  - name: Liquidez corrente
    expr: MEASURE(`Ativo circulante`) / NULLIF(MEASURE(`Passivo circulante`), 0)
    comment: Ativo circulante / passivo circulante. Abaixo de 1 = obrigações de curto prazo maiores que os ativos de curto prazo.
    synonyms: [índice de liquidez corrente, LC]
  - name: Liquidez seca
    expr: (MEASURE(`Ativo circulante`) - MEASURE(`Estoques`)) / NULLIF(MEASURE(`Passivo circulante`), 0)
    comment: (Ativo circulante − estoques) / passivo circulante.
    synonyms: [índice de liquidez seca, LS, acid test]
  - name: Endividamento geral
    expr: MEASURE(`Passivo exigível`) / NULLIF(MEASURE(`Ativo total`), 0)
    comment: (PC + PNC) / ativo total — parcela do ativo financiada por terceiros.
    synonyms: [grau de endividamento, endividamento]
  - name: Alavancagem
    expr: MEASURE(`Passivo exigível`) / NULLIF(MEASURE(`Patrimônio líquido`), 0)
    comment: (PC + PNC) / patrimônio líquido. Sem sentido econômico quando o PL é negativo.
    synonyms: [capital de terceiros sobre capital próprio, participação de terceiros]
  - name: Margem bruta
    expr: MEASURE(`Lucro bruto`) / NULLIF(MEASURE(`Receita líquida`), 0)
    comment: Lucro bruto / receita líquida.
  - name: Margem líquida
    expr: MEASURE(`Lucro líquido`) / NULLIF(MEASURE(`Receita líquida`), 0)
    comment: Lucro líquido / receita líquida.
  - name: ROE
    expr: MEASURE(`Lucro líquido`) / NULLIF(MEASURE(`Patrimônio líquido`), 0)
    comment: Lucro líquido / patrimônio líquido, sobre o período da DRE (não anualizado em períodos parciais).
    synonyms: [retorno sobre patrimônio, rentabilidade do PL]
$$
