# copel_emergencias
Projeto 1 - Engenheiro de dados Pleno

Pipeline de dados das **interrupções de energia da Copel (Paraná)**, coletadas a cada
15 minutos do painel público de emergências (`https://cdn.copel.com/aneel-informacoes`).
Os dados passam pelas camadas bronze, silver e gold no Unity Catalog. O projeto é
empacotado como **Databricks Asset Bundle** e publicado em produção por CI/CD.

O resultado responde a perguntas como:

- quantos consumidores estão sem energia agora, e em quais distritais e municípios;
- quanto tempo as interrupções **realmente** duram (a Copel publica o início, mas não o fim);
- como a quantidade de eventos e o estágio de contingência variam ao longo dos dias.

## Arquitetura

```mermaid
flowchart LR
    API[API pública Copel<br/>3 fontes JSON] -->|a cada 15 min<br/>retry + contrato| L[(Volume landing<br/>JSON por coleta)]
    L -->|Auto Loader<br/>schema explícito| B[bronze<br/>*_raw, append-only]
    B -->|stream incremental<br/>MERGE + quarentena| S[silver<br/>estado atual + histórico]
    S -->|SQL versionado<br/>INSERT OVERWRITE| G[gold<br/>eventos, resumos, indicadores]
    S -.-> Q[monitoramento.qualidade]
    G -.-> Q
    G --> D[Dashboard AI/BI<br/>e notebook de gráficos]
    Q --> A[Alertas SQL<br/>por e-mail]
```

| Camada | O que guarda | Como é escrita |
| --- | --- | --- |
| **landing** (volume) | o JSON de cada coleta, sem alteração | escrita atômica (`.tmp` + rename), só depois de validar as 3 fontes |
| **bronze** | 1 linha por arquivo coletado, com `_source_file`, `_ingested_at` e `_rescued_data` | Auto Loader (`availableNow`), tabela append-only |
| **silver** | interrupções atuais por localidade, histórico com duração real, equipes, contingência e população | stream incremental + `MERGE`; linhas inválidas vão para a quarentena |
| **gold** | tabelas prontas para consumo: eventos, resumos por distrital e município, histórico e indicadores diários | DDL fixa e comentada + `INSERT OVERWRITE ... BY NAME` |
| **monitoramento** | resultado de cada regra de qualidade em cada execução | append |

As tabelas e colunas estão descritas em [docs/dicionario_dados.md](docs/dicionario_dados.md).

## O que os dados da API escondem

Estas descobertas foram verificadas nos dados reais e moldaram o desenho do pipeline:

1. **Fuso UTC−6.** `data_inicio` e `previsao_restabelecimento` chegam no fuso UTC−6, e
   não no horário de Brasília. O pipeline converte para UTC. A regra
   `faixa_duracao_coerente` confere a conversão a cada execução, comparando a duração
   calculada com a faixa que a própria Copel publica.
2. **`data_inicio` muda entre coletas.** Em 367 de 848 localidades o início mudou, com
   mediana de 151 min e casos de até 22 h. Por isso ele não faz parte da chave. O
   histórico guarda o **menor** início informado e também a duração observada pelo
   próprio pipeline (`duracao_observada_h`), que não depende desse campo.
3. **A API publica 1 linha por ponto.** O mesmo bairro aparece várias vezes, com
   coordenadas e consumidores diferentes. Os pontos são **somados** por localidade
   (`qtd_pontos` registra quantos eram). A versão anterior descartava pontos e
   subcontava consumidores.
4. **Linhas duplicadas.** Em uma coleta, a API repetiu todas as linhas com 1 segundo de
   diferença no início. A deduplicação ignora `data_inicio`, e a regra
   `api_sem_pontos_repetidos` avisa quando isso acontece.
5. **A API não publica o fim.** Ela só mostra o que está **em andamento**. Quando uma
   localidade some entre duas coletas, a interrupção é considerada encerrada. O fim
   estimado é a primeira coleta em que ela já não aparece, e `precisao_fim_min` registra
   a incerteza (o intervalo entre as coletas).

## Estrutura

```
databricks.yml                         # bundle: artefato wheel, variáveis, targets dev e prod
resources/
  copel_emergencias.job.yml            # job bronze -> silver -> gold (serverless, a cada 15 min)
  copel_manutencao.job.yml             # retenção semanal do volume landing
  copel_alertas.yml                    # alertas SQL: dados atrasados e regras de qualidade
  copel_dashboard.yml                  # dashboard AI/BI
src/copel_emergencias/                 # pacote Python (vira um .whl no deploy)
  config.py  log.py                    # parâmetros (--catalog) e log padronizado
  api.py                               # coleta: retry, validação do contrato, escrita atômica
  esquemas.py                          # contrato das fontes (schemas explícitos)
  transformacoes.py                    # regras de negócio puras (testadas localmente)
  qualidade.py                         # regras de qualidade (erro x alerta)
  migracoes.py                         # versão de schema e backup das tabelas antigas
  governanca.py                        # tags e descrições no Unity Catalog
  bronze/ silver/ gold/ manutencao/    # main.py de cada tarefa (entry points do wheel)
src/dashboards/copel_interrupcoes.lvdash.json
notebooks/graficos_copel.py            # gráficos plotly sobre a gold
notebooks/exploracao/                  # notebooks originais (exploração, não vão ao deploy)
tests/                                 # pytest com PySpark local
.github/workflows/                     # CI (lint, testes, validate) e deploy em prod
docs/                                  # dicionário de dados, operação e CI/CD
```

## Como rodar

### Pré-requisitos

- Workspace Databricks com Unity Catalog e computação serverless.
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) autenticada (testado com a v1.30; versões antigas não conhecem os
  recursos `alerts` e `dashboards` do bundle).
  O host fica só no seu `~/.databrickscfg`, nunca no repositório:

  ```
  databricks auth login --host https://<seu-workspace>.cloud.databricks.com
  ```

- [uv](https://docs.astral.sh/uv/), usado para gerar o wheel e rodar os testes. O
  `.python-version` fixa o Python 3.12, porque o PySpark 3.5 dos testes não funciona no
  Python 3.14.
- Os catálogos `copel_dev` (dev) e `copel` (prod) precisam existir. Schemas, volumes e
  tabelas são criados pela própria tarefa bronze.

### Desenvolvimento

```
uv sync                                  # ambiente local
uv run ruff check . && uv run pytest     # lint e testes (precisa de Java 8+ para o PySpark)
databricks bundle validate
databricks bundle deploy -t dev          # job "[dev <usuário>] copel_emergencias", agendamento pausado
databricks bundle run copel_emergencias -t dev
```

No target `dev`, tudo grava no catálogo `copel_dev`, os alertas ficam pausados e os
e-mails vão para quem fez o deploy.

### Produção

O deploy em produção é feito pelo GitHub Actions quando há merge na `main`, com
aprovação do ambiente `production`, e roda com um service principal. O passo a passo
(permissões, secrets, proteção da branch) está em [docs/cicd.md](docs/cicd.md).

## Qualidade de dados

Cada execução avalia as regras de `qualidade.py` e grava o resultado em
`<catálogo>.monitoramento.qualidade`:

- **erro**: a regra falha a tarefa (por exemplo, chave duplicada ou fim antes do início);
- **alerta**: só registra (por exemplo, campo novo na API ou coordenada fora do Paraná).

Linhas que não podem ser usadas (sem identificador, sem início ou com consumidores
negativos) vão para `silver.interrupcoes_quarentena`, com o motivo. A página
"Qualidade dos dados" do dashboard mostra o resultado mais recente de cada regra.

O que fazer quando um alerta chega está em [docs/operacao.md](docs/operacao.md).

## Visualização

- **Dashboard AI/BI** "COPEL: interrupções de energia no Paraná", publicado pelo bundle,
  com três páginas: *Agora*, *Histórico* e *Qualidade dos dados*.
- **Notebook** `notebooks/graficos_copel.py`, com filtros de catálogo e distrital. Mostra
  indicadores, consumidores por distrital, municípios mais atingidos, mapa, duração e
  tipo dos eventos, contingência e o histórico de duração real.

## Segurança

- Host, tokens e senhas não ficam no repositório. A CLI usa o perfil de
  `~/.databrickscfg` ou variáveis de ambiente, e o CI usa OAuth M2M com os secrets do
  GitHub.
- O `.gitignore` bloqueia `.env`, `.databrickscfg`, chaves (`*.pem`, `*.key`…) e arquivos
  de credenciais.
- Em produção, o job roda como service principal, com permissões mínimas no catálogo
  `copel`.

## Limitações conhecidas

- A duração real tem incerteza igual ao intervalo entre coletas (cerca de 15 min). Se o
  job ficar parado, o fim de quem sumiu nesse período fica impreciso, e
  `precisao_fim_min` mostra isso.
- O início informado pela Copel não é confiável (item 2 acima). Para comparações,
  prefira `duracao_observada_h`, que é um limite inferior.
- O estágio de contingência (`silver.contingencia`) vem de outra fonte da API. Os totais
  dele não batem exatamente com a soma do mapa de interrupções.
- A população é de habitantes, não de unidades consumidoras.
