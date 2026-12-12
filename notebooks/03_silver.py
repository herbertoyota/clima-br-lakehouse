# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver com contrato
# MAGIC
# MAGIC **Tabela:** `<catalogo>.silver.clima_diario`
# MAGIC
# MAGIC | Contrato | Decisão |
# MAGIC |---|---|
# MAGIC | **Grão** | 1 linha por cidade por dia (`cidade`, `data`) |
# MAGIC | **Chave do MERGE** | `cidade` + `data` |
# MAGIC | **Versão** | A API não tem id nem campo de "última atualização". A versão são **as próprias medições**: uma linha só é atualizada se alguma medição mudou. Isso acontece de verdade: os dias recentes chegam como dado preliminar e são substituídos pela reanálise final dias depois. Usar a hora da ingestão como versão faria toda reextração regravar a tabela inteira, e o segundo MERGE nunca daria 0. |
# MAGIC | **Tipos** | `data` texto `AAAA-MM-DD` → `DATE`; medições → `DECIMAL(5,1)` (a API entrega uma casa decimal) |
# MAGIC | **Escopo** | A partir de `data_inicio_escopo` (padrão 2000-01-01): 25+ anos completos, o bastante para ver tendência. A contagem do que saiu está abaixo. |

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "clima_br")
dbutils.widgets.text("cidades", "sao_paulo,rio_de_janeiro,porto_alegre")
dbutils.widgets.text("data_inicio_escopo", "2000-01-01")

catalogo = dbutils.widgets.get("catalogo")
cidades = [c.strip() for c in dbutils.widgets.get("cidades").split(",") if c.strip()]
inicio_escopo = dbutils.widgets.get("data_inicio_escopo")
tabela = f"{catalogo}.silver.clima_diario"

NOMES = {"sao_paulo": "São Paulo", "rio_de_janeiro": "Rio de Janeiro", "porto_alegre": "Porto Alegre"}

# COMMAND ----------

# MAGIC %md ## Contrato: CREATE TABLE com schema explícito e COMMENT nas colunas

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {tabela} (
  cidade             STRING        NOT NULL COMMENT 'Identificador da cidade (sao_paulo, rio_de_janeiro, porto_alegre). Parte da chave.',
  nome_cidade        STRING                 COMMENT 'Nome legível da cidade',
  data               DATE          NOT NULL COMMENT 'Dia de referência, no fuso America/Sao_Paulo. Parte da chave.',
  temp_max_c         DECIMAL(5,1)  NOT NULL COMMENT 'Temperatura máxima do dia a 2 m, em °C',
  temp_min_c         DECIMAL(5,1)  NOT NULL COMMENT 'Temperatura mínima do dia a 2 m, em °C',
  temp_media_c       DECIMAL(5,1)  NOT NULL COMMENT 'Temperatura média do dia a 2 m, em °C',
  precipitacao_mm    DECIMAL(6,1)  NOT NULL COMMENT 'Chuva acumulada no dia, em mm',
  dq_inconsistente   BOOLEAN       NOT NULL COMMENT 'Data quality: TRUE quando a medição foge da faixa plausível ou min > média > max não vale. A linha fica, mas a Gold não usa.',
  _extracao          STRING                 COMMENT 'Data da extração da API que trouxe estes valores',
  _arquivo_origem    STRING                 COMMENT 'Arquivo da landing de onde a linha veio',
  _atualizado_em     TIMESTAMP              COMMENT 'Quando a linha foi inserida ou teve alguma medição alterada pelo MERGE'
)
COMMENT 'Clima diário de capitais brasileiras (Open-Meteo). Grão: 1 linha por cidade por dia. Chave: (cidade, data). Versão: as medições.'
""")

# COMMAND ----------

# MAGIC %md ## Leitura da Bronze e conversão de tipos

# COMMAND ----------

bronze = None
for cidade in cidades:
    df = spark.table(f"{catalogo}.bronze.clima_{cidade}")
    bronze = df if bronze is None else bronze.unionByName(df)

n_bronze = bronze.count()

convertido = bronze.select(
    "cidade",
    F.expr("try_cast(data AS DATE)").alias("data"),
    F.col("temperature_2m_max").cast("decimal(5,1)").alias("temp_max_c"),
    F.col("temperature_2m_min").cast("decimal(5,1)").alias("temp_min_c"),
    F.col("temperature_2m_mean").cast("decimal(5,1)").alias("temp_media_c"),
    F.col("precipitation_sum").cast("decimal(6,1)").alias("precipitacao_mm"),
    "_extracao",
    "_arquivo_origem",
)

# COMMAND ----------

# MAGIC %md ## Olhar o dado antes de escrever as regras
# MAGIC As regras R2 e R4 saíram daqui: onde estão os `null` e quais são os extremos de cada cidade.

# COMMAND ----------

def nulos(c):
    return F.sum(F.col(c).isNull().cast("int"))

display(
    convertido.groupBy("cidade").agg(
        F.count("*").alias("dias"),
        F.min("data").alias("primeira_data"),
        F.max("data").alias("ultima_data"),
        F.min("temp_min_c").alias("menor_min"),
        F.max("temp_max_c").alias("maior_max"),
        F.max("precipitacao_mm").alias("maior_chuva_dia"),
        nulos("temp_max_c").alias("max_nulos"),
        nulos("precipitacao_mm").alias("chuva_nula"),
        F.max(F.when(F.col("temp_max_c").isNotNull(), F.col("data"))).alias("ultima_data_com_medicao"),
    ).orderBy("cidade")
)

# COMMAND ----------

# MAGIC %md ## Escopo

# COMMAND ----------

no_escopo = convertido.filter(F.col("data").isNull() | (F.col("data") >= F.lit(inicio_escopo).cast("date")))
n_fora_escopo = n_bronze - no_escopo.count()
print(f"Escopo: data >= {inicio_escopo}. Linhas da Bronze fora do escopo (descartadas): {n_fora_escopo} de {n_bronze}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data quality
# MAGIC
# MAGIC | Regra | O que verifica | O que acontece com as linhas que violam |
# MAGIC |---|---|---|
# MAGIC | **R1** | Chave (`cidade`, `data`) sem nulo e sem repetição | **O Job falha.** Data que não converte ou dia repetido significa que a API mudou de formato; nenhuma linha dessa carga é confiável. |
# MAGIC | **R2** | Dia com todas as medições preenchidas | **Sai da Silver.** O perfil mostra que os `null` ficam nos últimos dias: a API ainda não publicou. Na próxima extração eles chegam e o MERGE insere. |
# MAGIC | **R3** | `temp_min ≤ temp_media ≤ temp_max` | **Fica, marcada** em `dq_inconsistente`. Uma medição incoerente não entra nas médias da Gold. |
# MAGIC | **R4** | Faixa plausível: temperaturas entre −10 °C e 50 °C, chuva entre 0 e 500 mm | **Fica, marcada** em `dq_inconsistente`. Os limites têm folga sobre os extremos do perfil acima: chuva forte de verdade (como a de Porto Alegre em 2024) é dado bom e não pode ser marcada. |

# COMMAND ----------

medicoes = ["temp_max_c", "temp_min_c", "temp_media_c", "precipitacao_mm"]
completo = F.lit(True)
for m in medicoes:
    completo = completo & F.col(m).isNotNull()

cond_r3 = ~((F.col("temp_min_c") <= F.col("temp_media_c")) & (F.col("temp_media_c") <= F.col("temp_max_c")))
cond_r4 = (
    (F.col("temp_min_c") < -10) | (F.col("temp_max_c") > 50)
    | (F.col("precipitacao_mm") < 0) | (F.col("precipitacao_mm") > 500)
)

r1_nulo = no_escopo.filter(F.col("cidade").isNull() | F.col("data").isNull()).count()
r1_dup = (
    no_escopo.filter(F.col("data").isNotNull())
    .groupBy("cidade", "data").count().filter("count > 1")
    .agg(F.coalesce(F.sum("count"), F.lit(0)).alias("n")).collect()[0]["n"]
)
r2 = no_escopo.filter(~completo).count()
completos = no_escopo.filter(completo)
r3 = completos.filter(cond_r3).count()
r4 = completos.filter(cond_r4).count()

display(spark.createDataFrame(
    [
        ("R1a", "chave sem nulo", int(r1_nulo), "Job falha"),
        ("R1b", "chave sem repetição", int(r1_dup), "Job falha"),
        ("R2", "todas as medições preenchidas", int(r2), "sai da Silver"),
        ("R3", "min <= média <= max", int(r3), "fica, marcada em dq_inconsistente"),
        ("R4", "medição dentro da faixa plausível", int(r4), "fica, marcada em dq_inconsistente"),
    ],
    "regra STRING, descricao STRING, linhas_violando INT, acao STRING",
))

if r2:
    print("Linhas que saem pela R2 (as mais recentes):")
    display(no_escopo.filter(~completo).orderBy(F.desc("data")).limit(20))

if r1_nulo or r1_dup:
    raise ValueError(f"R1 violada: {r1_nulo} chaves nulas e {r1_dup} linhas com chave repetida. Job interrompido.")

# COMMAND ----------

nomes = F.create_map(*[x for k, v in NOMES.items() for x in (F.lit(k), F.lit(v))])

fonte = (
    completos
    .withColumn("dq_inconsistente", cond_r3 | cond_r4)
    .select(
        "cidade",
        nomes[F.col("cidade")].alias("nome_cidade"),
        "data", "temp_max_c", "temp_min_c", "temp_media_c", "precipitacao_mm",
        "dq_inconsistente", "_extracao", "_arquivo_origem",
    )
)
fonte.createOrReplaceTempView("silver_fonte")
n_fonte = fonte.count()

# COMMAND ----------

# MAGIC %md ## MERGE por chave, com condição de versão

# COMMAND ----------

MERGE_SQL = f"""
MERGE INTO {tabela} AS t
USING silver_fonte AS s
ON t.cidade = s.cidade AND t.data = s.data
WHEN MATCHED AND (
     t.temp_max_c      <> s.temp_max_c
  OR t.temp_min_c      <> s.temp_min_c
  OR t.temp_media_c    <> s.temp_media_c
  OR t.precipitacao_mm <> s.precipitacao_mm
  OR t.dq_inconsistente <> s.dq_inconsistente
) THEN UPDATE SET
  t.nome_cidade = s.nome_cidade,
  t.temp_max_c = s.temp_max_c,
  t.temp_min_c = s.temp_min_c,
  t.temp_media_c = s.temp_media_c,
  t.precipitacao_mm = s.precipitacao_mm,
  t.dq_inconsistente = s.dq_inconsistente,
  t._extracao = s._extracao,
  t._arquivo_origem = s._arquivo_origem,
  t._atualizado_em = current_timestamp()
WHEN NOT MATCHED THEN INSERT
  (cidade, nome_cidade, data, temp_max_c, temp_min_c, temp_media_c, precipitacao_mm,
   dq_inconsistente, _extracao, _arquivo_origem, _atualizado_em)
VALUES
  (s.cidade, s.nome_cidade, s.data, s.temp_max_c, s.temp_min_c, s.temp_media_c, s.precipitacao_mm,
   s.dq_inconsistente, s._extracao, s._arquivo_origem, current_timestamp())
"""

display(spark.sql(MERGE_SQL))

# COMMAND ----------

# MAGIC %md ## Idempotência: o segundo MERGE tem que mexer em 0 linhas

# COMMAND ----------

m2 = spark.sql(MERGE_SQL)
display(m2)
afetadas = m2.collect()[0]["num_affected_rows"]
assert afetadas == 0, f"O segundo MERGE mexeu em {afetadas} linhas: a condição de versão não está segurando"
print("OK: segundo MERGE com 0 linhas afetadas.")

# COMMAND ----------

# MAGIC %md ## Conferência: Silver × Bronze

# COMMAND ----------

lista = ",".join(f"'{c}'" for c in cidades)
n_silver = spark.sql(f"SELECT count(*) AS n FROM {tabela} WHERE cidade IN ({lista})").collect()[0]["n"]

display(spark.createDataFrame(
    [
        ("linhas na Bronze", int(n_bronze)),
        ("(−) fora do escopo", int(n_fora_escopo)),
        ("(−) R2 medição ausente", int(r2)),
        ("(=) linhas que entram na Silver", int(n_fonte)),
        ("linhas na tabela Silver", int(n_silver)),
        ("   das quais marcadas por R3/R4", int(fonte.filter("dq_inconsistente").count())),
    ],
    "etapa STRING, linhas LONG",
))

assert n_bronze - n_fora_escopo - r2 == n_fonte, "A conta Bronze → Silver não fecha"
assert n_silver == n_fonte, f"A Silver tem {n_silver} linhas e a fonte {n_fonte}: há linhas antigas fora do escopo atual"
print(f"OK: {n_bronze} (Bronze) − {n_fora_escopo} (escopo) − {r2} (R2) = {n_fonte} = {n_silver} (Silver)")
