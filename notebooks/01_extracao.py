# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Extração: API Open-Meteo → volume `landing`
# MAGIC
# MAGIC **API:** Historical Weather (arquivo de reanálise) do Open-Meteo, pública e sem chave.
# MAGIC
# MAGIC `https://archive-api.open-meteo.com/v1/archive?latitude=..&longitude=..&start_date=AAAA-MM-DD&end_date=AAAA-MM-DD&daily=...&timezone=America/Sao_Paulo`
# MAGIC
# MAGIC O que a documentação diz e muda o código:
# MAGIC - Não há paginação: um pedido devolve o período inteiro, **em colunas** (`daily.time`, `daily.temperature_2m_max`, ...),
# MAGIC   uma lista por variável, todas do mesmo tamanho.
# MAGIC - Pedidos longos e com muitas variáveis "custam" mais da cota diária gratuita. Por isso a extração pede **um ano por vez**,
# MAGIC   e cada ano vira um arquivo.
# MAGIC - Os dias mais recentes chegam com atraso: o arquivo pode devolver `null` nos últimos dias. Isso vira regra de data quality na Silver.
# MAGIC
# MAGIC **Fatia (parâmetro):** `cidade`. As coordenadas de cada cidade estão no dicionário `CIDADES`.
# MAGIC
# MAGIC **Conferência contra a API:** a API devolve um dia por data pedida, então o total esperado é conhecido de antemão:
# MAGIC `end_date − start_date + 1` dias. Cada arquivo é conferido contra esse total e contra o que foi gravado.
# MAGIC
# MAGIC **Organização da landing:** `/Volumes/<catalogo>/bronze/landing/open_meteo/cidade=<cidade>/extracao=<AAAA-MM-DD>/ano=<AAAA>.json`
# MAGIC e um `_manifest.json` com as contagens. Rodar duas vezes no mesmo dia apaga e regrava a mesma pasta: a extração é idempotente.

# COMMAND ----------

import json
import os
import time
from datetime import date, timedelta

import requests

CIDADES = {
    "sao_paulo":      {"nome": "São Paulo",      "latitude": -23.5475, "longitude": -46.6361},
    "rio_de_janeiro": {"nome": "Rio de Janeiro", "latitude": -22.9064, "longitude": -43.1822},
    "porto_alegre":   {"nome": "Porto Alegre",   "latitude": -30.0331, "longitude": -51.2300},
}
VARIAVEIS = ["temperature_2m_max", "temperature_2m_min", "temperature_2m_mean", "precipitation_sum"]
URL = "https://archive-api.open-meteo.com/v1/archive"

dbutils.widgets.text("catalogo", "clima_br")
dbutils.widgets.text("cidade", "sao_paulo")
dbutils.widgets.text("data_inicial", "2000-01-01")
dbutils.widgets.text("data_final", "")   # vazio = ontem

catalogo = dbutils.widgets.get("catalogo")
cidade = dbutils.widgets.get("cidade").strip()
assert cidade in CIDADES, f"Cidade '{cidade}' não está em CIDADES: {list(CIDADES)}"

data_inicial = date.fromisoformat(dbutils.widgets.get("data_inicial"))
data_final_txt = dbutils.widgets.get("data_final").strip()
data_final = date.fromisoformat(data_final_txt) if data_final_txt else date.today() - timedelta(days=1)

hoje = date.today().isoformat()
pasta = f"/Volumes/{catalogo}/bronze/landing/open_meteo/cidade={cidade}/extracao={hoje}"

print(f"{CIDADES[cidade]['nome']} | {data_inicial} → {data_final}")
print(f"Destino: {pasta}")

# COMMAND ----------

# MAGIC %md ## Teste de conexão
# MAGIC No Free Edition o serverless só sai para alguns domínios. Este teste falha cedo, com mensagem clara, se o Open-Meteo estiver bloqueado.

# COMMAND ----------

c = CIDADES[cidade]
try:
    teste = requests.get(URL, params={
        "latitude": c["latitude"], "longitude": c["longitude"],
        "start_date": "2024-01-01", "end_date": "2024-01-02",
        "daily": "temperature_2m_max", "timezone": "America/Sao_Paulo",
    }, timeout=30)
    print("Status:", teste.status_code, "|", teste.text[:200])
    teste.raise_for_status()
except requests.exceptions.ConnectionError as e:
    raise RuntimeError("Não consegui chegar em archive-api.open-meteo.com a partir do serverless.") from e

# COMMAND ----------

# MAGIC %md ## Um pedido por ano

# COMMAND ----------

def buscar(ini: date, fim: date, tentativas: int = 4) -> dict:
    params = {
        "latitude": c["latitude"],
        "longitude": c["longitude"],
        "start_date": ini.isoformat(),
        "end_date": fim.isoformat(),
        "daily": ",".join(VARIAVEIS),
        "timezone": "America/Sao_Paulo",
    }
    for tentativa in range(1, tentativas + 1):
        r = requests.get(URL, params=params, timeout=90)
        if r.status_code == 200:
            return r.json()
        print(f"  tentativa {tentativa}: status {r.status_code} ({r.text[:200]})")
        if r.status_code == 400:   # pedido inválido: repetir não adianta
            break
        time.sleep(5 * tentativa)
    raise RuntimeError(f"API falhou para {ini} → {fim}: {r.status_code} {r.text[:300]}")


dbutils.fs.rm(pasta, True)   # idempotência: a extração do dia é sempre regravada inteira
os.makedirs(pasta, exist_ok=True)

partes = []
for ano in range(data_inicial.year, data_final.year + 1):
    ini = max(date(ano, 1, 1), data_inicial)
    fim = min(date(ano, 12, 31), data_final)
    resposta = buscar(ini, fim)

    arquivo = f"{pasta}/ano={ano}.json"
    with open(arquivo, "w", encoding="utf-8") as f:
        json.dump(resposta, f, ensure_ascii=False)

    with open(arquivo, encoding="utf-8") as f:
        relido = json.load(f)

    esperado = (fim - ini).days + 1
    tamanhos = {v: len(relido["daily"].get(v, [])) for v in ["time"] + VARIAVEIS}
    partes.append({
        "arquivo": os.path.basename(arquivo),
        "data_inicial": ini.isoformat(),
        "data_final": fim.isoformat(),
        "dias_esperados": esperado,
        "dias_api": len(resposta["daily"]["time"]),
        "dias_arquivo": tamanhos["time"],
        "listas_do_mesmo_tamanho": len(set(tamanhos.values())) == 1,
        "primeira_data_ok": relido["daily"]["time"][0] == ini.isoformat(),
        "ultima_data_ok": relido["daily"]["time"][-1] == fim.isoformat(),
    })
    print(f"  {ano}: {len(resposta['daily']['time'])} dias")
    time.sleep(0.5)   # gentileza com a API

# COMMAND ----------

# MAGIC %md ## Conferência: landing × API

# COMMAND ----------

manifest = {
    "cidade": cidade,
    "nome": c["nome"],
    "latitude": c["latitude"],
    "longitude": c["longitude"],
    "extracao": hoje,
    "data_inicial": data_inicial.isoformat(),
    "data_final": data_final.isoformat(),
    "total_dias": sum(p["dias_arquivo"] for p in partes),
    "partes": partes,
}
with open(f"{pasta}/_manifest.json", "w", encoding="utf-8") as f:
    json.dump(manifest, f, ensure_ascii=False, indent=2)

display(spark.createDataFrame(partes))

divergentes = [
    p for p in partes
    if not (p["dias_esperados"] == p["dias_api"] == p["dias_arquivo"]
            and p["listas_do_mesmo_tamanho"] and p["primeira_data_ok"] and p["ultima_data_ok"])
]
assert not divergentes, f"Landing não bate com a API: {divergentes}"

total_esperado = (data_final - data_inicial).days + 1
assert manifest["total_dias"] == total_esperado
print(f"OK: {total_esperado} dias pedidos = {manifest['total_dias']} dias na landing, em {len(partes)} arquivos.")
