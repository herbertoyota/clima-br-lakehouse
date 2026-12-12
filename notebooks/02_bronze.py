# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze parametrizada
# MAGIC
# MAGIC Um notebook só para todas as cidades. O único parâmetro é `cidade`; dele saem:
# MAGIC - **a landing:** a pasta `extracao=` mais recente de `.../landing/open_meteo/cidade=<cidade>/`
# MAGIC - **a tabela:** `<catalogo>.bronze.clima_<cidade>`
# MAGIC
# MAGIC A API devolve listas em colunas (uma lista por variável). A Bronze só **desdobra** essas listas em uma linha por dia,
# MAGIC sem limpar nem converter nada: a data continua texto e os `null` continuam `null`.
# MAGIC Cada execução substitui o snapshot da cidade (overwrite), então rodar de novo dá o mesmo resultado.

# COMMAND ----------

import json
from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "clima_br")
dbutils.widgets.text("cidade", "sao_paulo")

catalogo = dbutils.widgets.get("catalogo")
cidade = dbutils.widgets.get("cidade").strip()

landing_cidade = f"/Volumes/{catalogo}/bronze/landing/open_meteo/cidade={cidade}"
extracoes = sorted(f.name.rstrip("/") for f in dbutils.fs.ls(landing_cidade) if f.name.startswith("extracao="))
assert extracoes, f"Nenhuma extração encontrada em {landing_cidade}. Rode o 01_extracao antes."

extracao = extracoes[-1]
pasta = f"{landing_cidade}/{extracao}"
tabela = f"{catalogo}.bronze.clima_{cidade}"

print(f"Landing: {pasta}")
print(f"Tabela:  {tabela}")

# COMMAND ----------

with open(f"{pasta}/_manifest.json", encoding="utf-8") as f:
    manifest = json.load(f)

esquema = """
  latitude DOUBLE, longitude DOUBLE, elevation DOUBLE, timezone STRING,
  daily STRUCT<
    time ARRAY<STRING>,
    temperature_2m_max ARRAY<DOUBLE>,
    temperature_2m_min ARRAY<DOUBLE>,
    temperature_2m_mean ARRAY<DOUBLE>,
    precipitation_sum ARRAY<DOUBLE>
  >
"""

bruto = (
    spark.read.option("multiLine", True).schema(esquema)
    .json(f"{pasta}/ano=*.json")
    .withColumn("_arquivo_origem", F.col("_metadata.file_path"))
)

df = (
    bruto
    .select("*", F.posexplode("daily.time").alias("pos", "data"))
    .select(
        F.lit(cidade).alias("cidade"),
        "data",
        F.col("daily.temperature_2m_max")[F.col("pos")].alias("temperature_2m_max"),
        F.col("daily.temperature_2m_min")[F.col("pos")].alias("temperature_2m_min"),
        F.col("daily.temperature_2m_mean")[F.col("pos")].alias("temperature_2m_mean"),
        F.col("daily.precipitation_sum")[F.col("pos")].alias("precipitation_sum"),
        "latitude", "longitude", "elevation", "timezone",
        F.lit(extracao.split("=", 1)[1]).alias("_extracao"),
        "_arquivo_origem",
        F.current_timestamp().alias("_ingerido_em"),
    )
)

df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabela)

spark.sql(f"""
COMMENT ON TABLE {tabela} IS
'Bronze de {manifest["nome"]}: a extração {manifest["extracao"]} da API Open-Meteo desdobrada em uma linha por dia, sem limpeza'
""")

# COMMAND ----------

# MAGIC %md ## Conferência: Bronze × landing (manifest)

# COMMAND ----------

bronze = spark.table(tabela)
n_bronze = bronze.count()

por_arquivo = {
    r["arquivo"]: r["n"]
    for r in bronze.groupBy(F.element_at(F.split("_arquivo_origem", "/"), -1).alias("arquivo"))
                   .agg(F.count("*").alias("n")).collect()
}
conferencia = [
    {"arquivo": p["arquivo"], "dias_landing": p["dias_arquivo"], "linhas_bronze": por_arquivo.get(p["arquivo"], 0)}
    for p in manifest["partes"]
]
display(spark.createDataFrame(conferencia))

assert n_bronze == manifest["total_dias"], f"Bronze tem {n_bronze} linhas, a landing tem {manifest['total_dias']} dias"
assert all(c["dias_landing"] == c["linhas_bronze"] for c in conferencia), "Divergência por arquivo"
print(f"OK: {n_bronze} linhas na Bronze = {manifest['total_dias']} dias na landing.")
