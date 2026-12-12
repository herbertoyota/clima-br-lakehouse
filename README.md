# Clima BR Lakehouse

Projeto final do curso: um lakehouse no **Databricks Free Edition** que leva o clima histórico diário de três capitais brasileiras da **API Open-Meteo** até a camada Gold, com Unity Catalog, Delta, MERGE idempotente, data quality e um Job descrito em `databricks.yml`.

## A pergunta

> **Os dias de calor extremo estão ficando mais frequentes em São Paulo, no Rio de Janeiro e em Porto Alegre?**

A Gold conta, por cidade e por ano, os dias com máxima de 30 °C ou mais e de 35 °C ou mais, e compara a primeira década (2000–2009) com os últimos dez anos completos.

**Resultado** (média de dias por ano, anos completos; dados até 2026-12-10):

| Cidade | Dias ≥ 30 °C, 2000–2009 | Dias ≥ 30 °C, últimos 10 anos | Dias ≥ 35 °C, 2000–2009 | Dias ≥ 35 °C, últimos 10 anos | Temp. média 2000–2009 | Temp. média últimos 10 anos |
|---|---|---|---|---|---|---|
| São Paulo | 15,8 | **36,5** | 0,1 | 1,4 | 19,64 °C | 19,49 °C |
| Porto Alegre | 52,2 | **64,7** | 2,7 | **7,8** | 19,50 °C | 19,76 °C |
| Rio de Janeiro | 110,2 | 81,4 | 6,8 | 7,7 | 23,58 °C | 23,65 °C |

**Leitura:** em São Paulo, os dias com máxima de 30 °C ou mais mais que dobraram; em Porto Alegre, os dias de 35 °C ou mais quase triplicaram. O Rio vai na direção contrária nos dias de 30 °C, mas também ganhou dias de 35 °C. A temperatura média quase não mudou: o que cresceu foram os extremos, não a média.

Limite da análise: o Open-Meteo entrega reanálise (ERA5) numa grade de dezenas de quilômetros, não a medição de uma estação na cidade. Serve para comparar tendências; os números absolutos podem diferir dos do INMET.

## A API

**Open-Meteo, Historical Weather API**: dados de reanálise, públicos e sem chave.

```
https://archive-api.open-meteo.com/v1/archive
  ?latitude=-23.5475&longitude=-46.6361
  &start_date=2024-01-01&end_date=2024-12-31
  &daily=temperature_2m_max,temperature_2m_min,temperature_2m_mean,precipitation_sum
  &timezone=America/Sao_Paulo
→ {"daily": {"time": ["2024-01-01", ...], "temperature_2m_max": [29.1, ...], ...}, ...}
```

O que a documentação diz e moldou o código:
- A resposta vem **em colunas**: uma lista por variável, todas do mesmo tamanho. A Bronze desdobra essas listas em uma linha por dia.
- Não há paginação. Mesmo assim, a extração pede **um ano por vez**: cada pedido fica leve para a cota gratuita, e cada ano vira um arquivo.
- A API devolve exatamente um dia por data pedida. Por isso o total esperado é conhecido antes da chamada, e é contra ele que a landing é conferida.
- Os últimos dias chegam com atraso (`null`). Isso virou a regra R2.

**Fatia:** a cidade, com as coordenadas fixas no notebook de extração.

| cidade | Nome | Latitude | Longitude |
|---|---|---|---|
| `sao_paulo` | São Paulo | −23,5475 | −46,6361 |
| `rio_de_janeiro` | Rio de Janeiro | −22,9064 | −43,1822 |
| `porto_alegre` | Porto Alegre | −30,0331 | −51,2300 |

> A primeira escolha foi o SGS do Banco Central (dólar e Selic), mas o serverless do Free Edition não alcança `api.bcb.gov.br` (só sai para domínios liberados). Um teste de conectividade mostrou que o Open-Meteo estava liberado, e o projeto mudou de API.

## Desenho das camadas

```
Open-Meteo ──► landing (volume) ──► bronze.clima_<cidade> ──► silver.clima_diario ──► gold.clima_mensal
 por cidade    JSON por cidade,      1 tabela por cidade,       1 linha por cidade       gold.extremos_anual
 e por ano     extração e ano        1 linha por dia            por dia, tipado, DQ
```

| Camada | Objeto | O que promete |
|---|---|---|
| Landing | `/Volumes/clima_br/bronze/landing/open_meteo/cidade=<cidade>/extracao=<AAAA-MM-DD>/ano=<AAAA>.json` + `_manifest.json` | O JSON exatamente como a API devolveu, com as contagens de cada arquivo |
| Bronze | `bronze.clima_sao_paulo`, `bronze.clima_rio_de_janeiro`, `bronze.clima_porto_alegre` | A última extração desdobrada em uma linha por dia, sem limpeza, com `_extracao`, `_arquivo_origem` e `_ingerido_em` |
| Silver | `silver.clima_diario` | Contrato: schema explícito, tipos certos, grão e chave garantidos, data quality |
| Gold | `gold.clima_mensal`, `gold.extremos_anual` | Cada tabela responde a uma pergunta |

### Notebooks

| Notebook | Faz |
|---|---|
| `00_setup.py` | Catálogo `clima_br`, schemas `bronze/silver/gold` e volume `landing` |
| `01_extracao.py` | API → landing, parametrizado por `cidade`, com teste de conexão, retries e conferência |
| `02_bronze.py` | Landing → Bronze. Widget `cidade`; a pasta e a tabela saem do parâmetro |
| `03_silver.py` | Bronze → Silver: tipos, escopo, data quality e MERGE |
| `04_gold.py` | Silver → as duas Gold, a conferência e a resposta |

## Decisões

| Decisão | Escolha | Por quê |
|---|---|---|
| **Grão da Silver** | 1 linha por cidade por dia | É o grão em que a API publica os dados diários |
| **Chave do MERGE** | (`cidade`, `data`) | A API não tem id. Cidade + dia identifica uma medição de forma única e estável |
| **Versão** | As próprias medições (`WHEN MATCHED AND` alguma medição mudou) | A API não tem campo de última atualização, mas os dias recentes são revisados quando sai a reanálise final. A linha muda só se o número mudou. Usar a hora da ingestão como versão faria toda reextração regravar a tabela inteira, e o segundo MERGE nunca daria 0 |
| **Escopo** | A partir de 2000-01-01 | 25+ anos completos, o bastante para comparar décadas. Linhas fora do escopo nesta execução: 0 de 29.523, porque a extração já começa em 2000-01-01; a regra fica para quando `data_inicial` for anterior |
| **Parâmetro da Bronze** | `cidade` | A fatia natural: a API é consultada por coordenada |
| **Bronze** | Overwrite do snapshot da cidade | A extração traz sempre o histórico inteiro; a Bronze espelha a última extração e é idempotente |

## Data quality (Silver)

As regras saíram do perfil do dado, que o `03_silver` mostra antes delas (extremos e posição dos `null` por cidade).

| Regra | Verifica | Linhas que violam | O que acontece |
|---|---|---|---|
| R1a | Chave sem nulo | 0 | O Job falha |
| R1b | Chave sem repetição | 0 | O Job falha |
| R2 | Todas as medições preenchidas | 0 (a extração foi até 2026-12-10, dia já publicado) | A linha sai da Silver. São os últimos dias, ainda não publicados; a próxima extração traz o dado e o MERGE insere |
| R3 | min ≤ média ≤ max | 0 | A linha fica, marcada em `dq_inconsistente`; a Gold não usa |
| R4 | Temperatura entre −10 e 50 °C; chuva entre 0 e 500 mm | 0 | A linha fica, marcada em `dq_inconsistente`. Chuva extrema real (Porto Alegre, 2024) é dado bom e não deve ser marcada, por isso a folga |

## Conferências

| Onde | Como | Resultado |
|---|---|---|
| Landing × API | Dias esperados (fim − início + 1) = dias na resposta = dias no arquivo, por ano; listas do mesmo tamanho; primeira e última data certas | 9.841 dias pedidos = 9.841 dias na landing, em 27 arquivos, para cada uma das 3 cidades |
| Bronze × landing | Linhas da Bronze = total do `_manifest.json`, por arquivo | 9.841 linhas por cidade; 29.523 no total |
| Silver × Bronze | Bronze − escopo − R2 = linhas da Silver | 29.523 − 0 − 0 = 29.523 = 29.523 na Silver |
| Gold × Silver | `qtd_dias`, chuva total e soma das médias de cada Gold = os mesmos números da Silver (sem linhas marcadas) | bate nas 5 medidas |
| Idempotência | Primeiro MERGE: 29.523 inseridas, 0 atualizadas. Segundo MERGE na mesma execução | 0 linhas afetadas |

## Job

`databricks.yml` define o Job `lakehouse-clima-br`, que roda em serverless:

```
        ┌─ extracao_sao_paulo ────── bronze_sao_paulo ──────┐
setup ──┼─ extracao_rio_de_janeiro ─ bronze_rio_de_janeiro ─┼─ silver ── gold
        └─ extracao_porto_alegre ─── bronze_porto_alegre ───┘
```

- **Parâmetros do Job:** `catalogo`, `data_inicial`, `data_final` (vazio = ontem), `cidades`, `data_inicio_escopo`
- **Parâmetro das tasks:** `cidade` nas extrações e nas Bronze. É o mesmo notebook rodando para cada cidade

Para rodar: no Git folder, abra o painel do bundle, clique em **Deploy** e depois em **Run** no job `lakehouse-clima-br`.

## Chave de API

O Open-Meteo é público e não usa chave. O requisito 10 não se aplica, e nenhum segredo existe neste repositório.
