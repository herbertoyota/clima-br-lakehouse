# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup do Unity Catalog
# MAGIC
# MAGIC Cria o catálogo do projeto, os schemas `bronze`, `silver` e `gold` e o volume `landing`
# MAGIC (dentro do schema `bronze`, onde ficam os arquivos crus que a API devolve).
# MAGIC
# MAGIC Tudo com `IF NOT EXISTS`: rodar de novo não muda nada.

# COMMAND ----------

dbutils.widgets.text("catalogo", "clima_br")
catalogo = dbutils.widgets.get("catalogo")
print(f"Catálogo: {catalogo}")

# COMMAND ----------

spark.sql(f"""
CREATE CATALOG IF NOT EXISTS {catalogo}
COMMENT 'Lakehouse de clima histórico diário de capitais brasileiras (API Open-Meteo)'
""")

schemas = {
    "bronze": "Cópia da API: uma tabela por cidade, uma linha por dia, valores como vieram, com metadados de origem",
    "silver": "Dado limpo e tipado, com contrato (grão, chave, versão) e regras de data quality",
    "gold": "Tabelas de resposta: cada uma responde a uma pergunta de negócio",
}
for schema, comentario in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema} COMMENT '{comentario}'")

spark.sql(f"""
CREATE VOLUME IF NOT EXISTS {catalogo}.bronze.landing
COMMENT 'Arquivos JSON exatamente como vieram da API Open-Meteo, organizados por cidade, data de extração e ano'
""")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalogo}"))
display(spark.sql(f"SHOW VOLUMES IN {catalogo}.bronze"))
