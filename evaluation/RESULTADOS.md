# Avaliação do extrator — pós-processamento da DRE (27/nov/2026)

## Gabarito

Revisão dos analistas de crédito da TechFin na POC (mar/2026): 25 balanços, 42 registros
(empresa × exercício × entidade), 76 campos por registro, 3.192 campos revisados, 212
correções de valor. **93,4% dos campos aceitos sem correção** (versão do modelo da época).
Os valores revisados (com as correções aplicadas) são o gabarito abaixo. A planilha e os
textos dos balanços são dados do cliente e não estão no repositório.

## Método

`eval_dre_postprocess.py` faz **uma** chamada ao LLM por documento e aplica os dois
pós-processamentos (antigo e corrigido) sobre a **mesma** resposta, para isolar o efeito
do código. `eval_dre_offline.py` reconstrói a saída original do LLM (revertendo
`_postprocessed`) e reaplica o pós-processamento atual, sem novas chamadas.

Campos comparados (6 linhas-chave da DRE): Total Deduções, Receita Operacional Líquida,
Lucro Bruto, Total Despesas Operacionais, Lucro Operacional (EBIT), Lucro Líquido.
Tolerância: 0,5% ou R$ 1. Comparações: 202 (35 registros casados).

## Resultados

| Versão | Acerto vs. gabarito dos analistas |
|---|---|
| Saída do LLM, sem pós-processamento | 169/202 (84%) |
| Pós-processamento antigo (modelo v6) | 117/202 (**58%**) |
| Correção 1 — não reclassificar totais/subtotais da DRE | 149/202 (74%) |
| Correção 2 — manter total impresso no PDF e só avisar divergência; não cruzar DRE↔Balanço (modelo v7) | 169/202 (**84%**) |

- Correção 1 não teve regressão em relação ao pós-processamento antigo.
- Correção 2 teve 1 regressão em 202 (EBIT de um documento: o valor impresso foi mantido).
- 20 divergências entre total impresso e soma dos componentes passaram a aparecer como
  aviso em "Pontos de Atenção", em vez de serem "corrigidas" em silêncio.

## Causa raiz (modelo v6)

1. `_postprocess_reclassify` tratava totais da DRE como itens mal classificados: a fonte
   "DEDUÇÕES" casava com o alias de `impostos_incidentes_sobre_vendas` e o total era zerado;
   `total_despesas_operacionais` era movido para `despesas_gerais` e somado de novo.
2. A cascata pulava o recálculo de total zerado com componentes e sobrescrevia totais
   impressos com a soma de componentes incompletos.
3. Reclassificação cruzava demonstrativos (ex.: provisão de IRPJ da DRE virava imposto a
   recuperar no ativo).

## Genie Agent — benchmark (modo Chat)

10 perguntas com SQL de referência (`genie/build_genie_carteira.py`): 8/10 na 1ª rodada,
10/10 após 1 ajuste (instrução de "último exercício" restrita a indicadores; gabarito que
exigia coluna extra).
