# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold: tabelas de resposta
# MAGIC
# MAGIC **Pergunta de negócio:** *Os dias de calor extremo estão ficando mais frequentes em São Paulo, no Rio e em Porto Alegre?*
# MAGIC
# MAGIC | Tabela | Pergunta que responde |
# MAGIC |---|---|
# MAGIC | `gold.clima_mensal` | Como temperatura e chuva de cada cidade variaram mês a mês? |
# MAGIC | `gold.extremos_anual` | Quantos dias de calor (≥ 30 °C e ≥ 35 °C) e de chuva forte (≥ 50 mm) cada cidade teve por ano? |
# MAGIC
# MAGIC Regra comum: a Gold usa só linhas da Silver com `dq_inconsistente = FALSE`.
# MAGIC Cada tabela guarda `qtd_dias` e colunas `soma_*` justamente para a conferência contra a Silver.

# COMMAND ----------

dbutils.widgets.text("catalogo", "clima_br")
catalogo = dbutils.widgets.get("catalogo")
silver = f"{catalogo}.silver.clima_diario"


def comentar_colunas(tabela, comentarios):
    for coluna, texto in comentarios.items():
        texto = texto.replace("'", "\\'")
        spark.sql(f"ALTER TABLE {tabela} ALTER COLUMN {coluna} COMMENT '{texto}'")

# COMMAND ----------

# MAGIC %md ## gold.clima_mensal

# COMMAND ----------

t_mensal = f"{catalogo}.gold.clima_mensal"

spark.sql(f"""
CREATE OR REPLACE TABLE {t_mensal}
COMMENT 'Pergunta: como temperatura e chuva de cada cidade variaram mês a mês? Uma linha por cidade e mês, a partir da Silver sem linhas marcadas pela data quality.'
AS
SELECT
  cidade,
  nome_cidade,
  CAST(date_trunc('MONTH', data) AS DATE)            AS mes,
  CAST(round(avg(temp_media_c), 1) AS DECIMAL(5,1))  AS temp_media_c,
  CAST(round(avg(temp_max_c), 1) AS DECIMAL(5,1))    AS media_das_maximas_c,
  max(temp_max_c)                                    AS maior_maxima_c,
  min(temp_min_c)                                    AS menor_minima_c,
  sum(precipitacao_mm)                               AS chuva_total_mm,
  count_if(precipitacao_mm >= 1)                     AS dias_com_chuva,
  count(*)                                           AS qtd_dias,
  sum(temp_media_c)                                  AS soma_temp_media
FROM {silver}
WHERE NOT dq_inconsistente
GROUP BY cidade, nome_cidade, CAST(date_trunc('MONTH', data) AS DATE)
""")

comentar_colunas(t_mensal, {
    "cidade": "Identificador da cidade",
    "nome_cidade": "Nome legível da cidade",
    "mes": "Primeiro dia do mês de referência",
    "temp_media_c": "Média das temperaturas médias diárias do mês, em °C",
    "media_das_maximas_c": "Média das máximas diárias do mês, em °C",
    "maior_maxima_c": "Maior temperatura máxima do mês, em °C",
    "menor_minima_c": "Menor temperatura mínima do mês, em °C",
    "chuva_total_mm": "Chuva acumulada no mês, em mm",
    "dias_com_chuva": "Dias com pelo menos 1 mm de chuva",
    "qtd_dias": "Dias com medição válida no mês (conferência contra a Silver)",
    "soma_temp_media": "Soma das temperaturas médias diárias (conferência contra a Silver)",
})

display(spark.sql(f"SELECT * FROM {t_mensal} ORDER BY mes DESC, cidade LIMIT 36"))

# COMMAND ----------

# MAGIC %md ## gold.extremos_anual

# COMMAND ----------

t_anual = f"{catalogo}.gold.extremos_anual"

spark.sql(f"""
CREATE OR REPLACE TABLE {t_anual}
COMMENT 'Pergunta: quantos dias de calor e de chuva forte cada cidade teve por ano? Uma linha por cidade e ano, a partir da Silver sem linhas marcadas pela data quality.'
AS
SELECT
  cidade,
  nome_cidade,
  year(data)                                         AS ano,
  count_if(temp_max_c >= 30)                         AS dias_max_30_ou_mais,
  count_if(temp_max_c >= 35)                         AS dias_max_35_ou_mais,
  max(temp_max_c)                                    AS maior_maxima_c,
  CAST(round(avg(temp_media_c), 2) AS DECIMAL(5,2))  AS temp_media_anual_c,
  count_if(precipitacao_mm >= 50)                    AS dias_chuva_50mm_ou_mais,
  sum(precipitacao_mm)                               AS chuva_total_mm,
  count(*)                                           AS qtd_dias,
  count(*) >= 365                                    AS ano_completo
FROM {silver}
WHERE NOT dq_inconsistente
GROUP BY cidade, nome_cidade, year(data)
""")

comentar_colunas(t_anual, {
    "cidade": "Identificador da cidade",
    "nome_cidade": "Nome legível da cidade",
    "ano": "Ano de referência",
    "dias_max_30_ou_mais": "Dias com máxima de 30 °C ou mais",
    "dias_max_35_ou_mais": "Dias com máxima de 35 °C ou mais",
    "maior_maxima_c": "Maior temperatura máxima do ano, em °C",
    "temp_media_anual_c": "Média das temperaturas médias diárias do ano, em °C",
    "dias_chuva_50mm_ou_mais": "Dias com 50 mm de chuva ou mais",
    "chuva_total_mm": "Chuva acumulada no ano, em mm (conferência contra a Silver)",
    "qtd_dias": "Dias com medição válida no ano (conferência contra a Silver)",
    "ano_completo": "TRUE quando o ano tem todos os dias; o ano corrente fica FALSE e não deve ser comparado com anos cheios",
})

display(spark.sql(f"SELECT * FROM {t_anual} ORDER BY cidade, ano"))

# COMMAND ----------

# MAGIC %md ## Conferência: Gold × Silver
# MAGIC Contagem e somas de cada Gold têm que bater exatamente com a Silver filtrada pela mesma regra (sem linhas marcadas).

# COMMAND ----------

ref = spark.sql(f"""
SELECT count(*) AS dias, sum(precipitacao_mm) AS chuva, sum(temp_media_c) AS soma_temp
FROM {silver} WHERE NOT dq_inconsistente
""").collect()[0]

g1 = spark.sql(f"SELECT sum(qtd_dias) AS dias, sum(chuva_total_mm) AS chuva, sum(soma_temp_media) AS soma_temp FROM {t_mensal}").collect()[0]
g2 = spark.sql(f"SELECT sum(qtd_dias) AS dias, sum(chuva_total_mm) AS chuva FROM {t_anual}").collect()[0]

conferencia = [
    ("clima_mensal",   "dias",                str(g1["dias"]),      str(ref["dias"])),
    ("clima_mensal",   "chuva total (mm)",    str(g1["chuva"]),     str(ref["chuva"])),
    ("clima_mensal",   "soma temp. média",    str(g1["soma_temp"]), str(ref["soma_temp"])),
    ("extremos_anual", "dias",                str(g2["dias"]),      str(ref["dias"])),
    ("extremos_anual", "chuva total (mm)",    str(g2["chuva"]),     str(ref["chuva"])),
]
display(spark.createDataFrame(conferencia, "tabela STRING, medida STRING, gold STRING, silver STRING"))

divergentes = [c for c in conferencia if c[2] != c[3]]
assert not divergentes, f"Gold não bate com a Silver: {divergentes}"
print("OK: contagens e somas das duas Gold batem com a Silver.")

# COMMAND ----------

# MAGIC %md ## A resposta: o calor extremo está ficando mais frequente?
# MAGIC Média de dias por ano com máxima ≥ 30 °C e ≥ 35 °C, comparando a primeira década (2000–2009) com os últimos dez anos completos.

# COMMAND ----------

display(spark.sql(f"""
WITH anos AS (
  SELECT * FROM {t_anual} WHERE ano_completo
),
limite AS (SELECT max(ano) AS ultimo FROM anos)
SELECT
  nome_cidade,
  round(avg(CASE WHEN ano BETWEEN 2000 AND 2009 THEN dias_max_30_ou_mais END), 1)                 AS dias_30_por_ano_2000_2009,
  round(avg(CASE WHEN ano > (SELECT ultimo FROM limite) - 10 THEN dias_max_30_ou_mais END), 1)   AS dias_30_por_ano_ultimos_10,
  round(avg(CASE WHEN ano BETWEEN 2000 AND 2009 THEN dias_max_35_ou_mais END), 1)                 AS dias_35_por_ano_2000_2009,
  round(avg(CASE WHEN ano > (SELECT ultimo FROM limite) - 10 THEN dias_max_35_ou_mais END), 1)   AS dias_35_por_ano_ultimos_10,
  round(avg(CASE WHEN ano BETWEEN 2000 AND 2009 THEN temp_media_anual_c END), 2)                  AS temp_media_2000_2009,
  round(avg(CASE WHEN ano > (SELECT ultimo FROM limite) - 10 THEN temp_media_anual_c END), 2)    AS temp_media_ultimos_10
FROM anos
GROUP BY nome_cidade
ORDER BY nome_cidade
"""))
