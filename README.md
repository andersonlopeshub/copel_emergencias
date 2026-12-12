# copel_emergencias
Projeto 1 - Engenheiro de dados Pleno

Pipeline de dados que acompanha as **interrupções de energia da Copel no Paraná**. A
cada 15 minutos ele coleta o painel público de emergências da Copel, guarda o dado
bruto e o transforma, nas camadas **bronze → silver → gold** do Unity Catalog, em
tabelas prontas para análise, um dashboard e alertas.

O projeto roda no Databricks em computação serverless, é empacotado como **Databricks
Asset Bundle** (código Python em um pacote wheel) e chega à produção por **CI/CD com
GitHub Actions**, executado por um service principal.

**Tecnologias:** Python 3.12, PySpark, Delta Lake, Auto Loader, Structured Streaming,
Unity Catalog, Databricks Jobs (serverless), Databricks SQL (alertas e dashboard
AI/BI), Databricks Asset Bundles, uv, pytest, ruff, GitHub Actions.

---

## Sumário

1. [O problema](#1-o-problema)
2. [A fonte de dados](#2-a-fonte-de-dados)
3. [Arquitetura](#3-arquitetura)
4. [Como o pipeline funciona, passo a passo](#4-como-o-pipeline-funciona-passo-a-passo)
5. [O que os dados da API escondem](#5-o-que-os-dados-da-api-escondem)
6. [Como a duração real é calculada](#6-como-a-duração-real-é-calculada)
7. [Qualidade de dados](#7-qualidade-de-dados)
8. [Orquestração, alertas e manutenção](#8-orquestração-alertas-e-manutenção)
9. [Tabelas e consultas de exemplo](#9-tabelas-e-consultas-de-exemplo)
10. [Visualização](#10-visualização)
11. [Governança e segurança](#11-governança-e-segurança)
12. [Ambientes e CI/CD](#12-ambientes-e-cicd)
13. [Estrutura do repositório](#13-estrutura-do-repositório)
14. [Como rodar](#14-como-rodar)
15. [Testes](#15-testes)
16. [Decisões de projeto](#16-decisões-de-projeto)
17. [Limitações conhecidas](#17-limitações-conhecidas)
18. [Documentação complementar](#18-documentação-complementar)

---

## 1. O problema

A Copel mantém um painel público com as interrupções de energia **em andamento** no
Paraná. O painel mostra só o momento atual: quando a energia volta, a interrupção some e
não fica registro. A Copel também não publica quando cada interrupção terminou.

Este pipeline tira "fotos" do painel a cada 15 minutos e guarda todas elas. Comparando
uma foto com a seguinte, ele reconstrói o histórico que o painel não oferece. Com isso,
responde a perguntas como:

- quantos consumidores estão sem energia **agora**, e em quais distritais, municípios e
  bairros;
- quantas equipes de emergência estão alocadas em cada região;
- quanto tempo as interrupções **realmente** duram, desde o início até a volta da
  energia;
- quantos eventos começam por dia, quantos passam de 24 horas e como isso muda entre as
  regiões;
- como o estágio de contingência da Copel (de branco a marrom) varia ao longo dos dias.

## 2. A fonte de dados

São três endpoints JSON públicos, todos sob `https://cdn.copel.com/aneel-informacoes`:

| Fonte | Rota | O que traz | Frequência de coleta |
| --- | --- | --- | --- |
| `mapa_poligonos_data` | `/api/portal/mapa_poligonos_data` | as ocorrências em andamento (1 linha por ponto atingido, com bairro, município, distrital, início, previsão, consumidores e andamento do atendimento) e as equipes alocadas | a cada 15 min |
| `contingencia_copel` | `/api/portal/contingencia_copel` | o estágio de contingência do estado (nível, percentual, emergências, equipes disponíveis) | a cada 15 min |
| `validador_populacao` | `/api/portal/validador_populacao` | população e coordenadas dos municípios do Paraná | 1 vez por dia |

A população muda raramente, então é coletada uma vez por dia, o que poupa a API e o
armazenamento. Cada coleta completa ocupa cerca de 650 KB, ou cerca de 60 MB por dia.

## 3. Arquitetura

### Fluxograma: da API até a gold

```mermaid
flowchart TD
    subgraph API["API pública da Copel"]
        A1["mapa_poligonos_data<br/>ocorrências e equipes"]
        A2["contingencia_copel<br/>estágio de contingência"]
        A3["validador_populacao<br/>população, 1 vez por dia"]
    end

    subgraph LANDING["Landing (volume)"]
        L["JSON original de cada coleta<br/>fonte= / ano= / mes= / dia= / snapshot=.json"]
    end

    subgraph BRONZE["Bronze: dado bruto, só acréscimo"]
        B1["interrupcoes_raw"]
        B2["contingencia_raw"]
        B3["populacao_raw"]
    end

    subgraph SILVER["Silver: limpa, tipada e deduplicada"]
        S1["interrupcoes<br/>estado atual"]
        S2["equipes<br/>estado atual"]
        S4["snapshots<br/>coletas realizadas"]
        S3["interrupcoes_historico<br/>duração real"]
        SQ["interrupcoes_quarentena<br/>linhas rejeitadas"]
        S5["contingencia<br/>histórico"]
        S6["populacao<br/>referência"]
    end

    subgraph GOLD["Gold: pronta para consumo"]
        G1["eventos<br/>ocorrências em andamento"]
        G2["resumo_distrital"]
        G3["resumo_municipio"]
        G4["historico_eventos<br/>duração real por ocorrência"]
        G5["indicadores_diarios"]
    end

    A1 & A2 & A3 -->|"a cada 15 min: novas tentativas,<br/>validação do contrato, escrita atômica"| L
    L -->|"Auto Loader com schema explícito<br/>(só arquivos novos)"| B1 & B2 & B3
    B1 -->|"limpeza + MERGE"| S1 & S2 & S3 & S4
    B1 -.->|"linhas inválidas"| SQ
    B2 -->|"MERGE"| S5
    B3 -->|"MERGE"| S6
    S4 -.->|"coleta seguinte = fim estimado"| S3
    S1 --> G1
    G1 --> G2
    S2 --> G2
    S1 --> G3
    S6 --> G3
    S3 --> G4
    G4 --> G5
```

As setas contínuas são o fluxo dos dados. As tracejadas mostram as linhas inválidas
desviadas para a quarentena e o uso das coletas para estimar quando cada interrupção
terminou (veja a [seção 6](#6-como-a-duração-real-é-calculada)).

### Visão geral em texto

A mesma arquitetura, com o monitoramento e o consumo, para quando o visualizador não
desenhar o Mermaid:

```
 API pública da Copel (3 fontes JSON)
        │  a cada 15 min: novas tentativas, timeout e validação do contrato
        ▼
 LANDING  volume /Volumes/<catálogo>/bronze/landing    JSON original de cada coleta
        │  Auto Loader com schema explícito (só arquivos novos)
        ▼
 BRONZE   *_raw                                          1 linha por arquivo, só acréscimo
        │  leitura incremental + MERGE idempotente + quarentena
        ▼
 SILVER   estado atual, histórico, equipes,              dados limpos e deduplicados
          contingência, população, coletas
        │  SQL versionado + INSERT OVERWRITE
        ▼
 GOLD     eventos, resumos, histórico, indicadores       pronto para consumo
        │
        ├──► Dashboard AI/BI  e  notebook de gráficos
        │
 MONITORAMENTO  qualidade  ◄── regras avaliadas na silver e na gold
        └──► Alertas SQL por e-mail
```

| Camada | O que guarda | Como é escrita |
| --- | --- | --- |
| **landing** (volume) | o JSON de cada coleta, sem nenhuma alteração | escrita atômica (`.tmp` + rename), só depois de validar todas as fontes |
| **bronze** | 1 linha por arquivo coletado, com os campos do contrato e colunas de auditoria | Auto Loader (`availableNow`), tabelas append-only |
| **silver** | interrupções atuais, histórico com duração real, equipes, contingência, população e coletas | streams incrementais + `MERGE`; linhas inválidas vão para a quarentena |
| **gold** | tabelas prontas para consumo: eventos, resumos por distrital e município, histórico e indicadores diários | DDL fixa e comentada + `INSERT OVERWRITE ... BY NAME` |
| **monitoramento** | o resultado de cada regra de qualidade em cada execução | só acréscimo |

Cada camada tem um schema próprio no catálogo: `<catálogo>.bronze`, `.silver`, `.gold`
e `.monitoramento`. O catálogo é `copel` em produção e `copel_dev` em desenvolvimento.

## 4. Como o pipeline funciona, passo a passo

O job `copel_emergencias` tem três tarefas em sequência: **bronze → silver → gold**.
Cada tarefa é um ponto de entrada do pacote wheel (`bronze`, `silver`, `gold`) e recebe
o catálogo como parâmetro (`--catalog`). Todo o processamento usa o fuso UTC.

### 4.1 Tarefa bronze: extração e ingestão

Código: [api.py](src/copel_emergencias/api.py), [bronze/main.py](src/copel_emergencias/bronze/main.py), [esquemas.py](src/copel_emergencias/esquemas.py)

1. **Prepara o catálogo.** Cria, se ainda não existirem, os schemas `bronze`, `silver`,
   `gold` e `monitoramento`, e os volumes `landing` e `checkpoints`. Grava a descrição
   de cada schema.
2. **Migra tabelas antigas.** Se encontrar tabelas de um layout anterior, renomeia cada
   uma para `<tabela>_v<versão>_backup`, sem apagar nada (veja a
   [seção 11](#11-governança-e-segurança)).
3. **Extrai da API.** Baixa as fontes com uma sessão HTTP preparada para falhas:
   - até 4 novas tentativas, com espera crescente (2 s, 4 s, 8 s...), em falhas de
     rede e nas respostas HTTP 429, 500, 502, 503 e 504;
   - timeout de 10 s para conectar e 60 s para ler;
   - **validação do contrato**: a resposta precisa ser JSON e ter os campos
     obrigatórios com o tipo certo (por exemplo, `ocorrencias` e `equipes` como
     listas). Se algo vier errado, a tarefa falha com `ErroContratoAPI`.
4. **Grava no landing, só depois de validar tudo.** Se uma fonte falhar, nenhum arquivo
   é gravado. Cada arquivo é escrito como `.tmp` e depois renomeado, para que o Auto
   Loader nunca leia um JSON pela metade. O caminho é particionado por fonte e data:

   ```
   /Volumes/<catálogo>/bronze/landing/interrupcoes/
       fonte=mapa_poligonos_data/ano=2026/mes=12/dia=11/snapshot=2026-12-11T07-45-00.json
   ```

5. **Ingere na bronze com Auto Loader.** Um stream por fonte lê apenas os arquivos que
   ainda não foram processados e encerra (`trigger(availableNow=True)`). A leitura usa
   o **schema explícito** de `esquemas.py`, e não a inferência automática. Se a Copel
   publicar um campo novo, ele não quebra o pipeline: vai para a coluna
   `_rescued_data`, que é monitorada. Cada linha ganha colunas de auditoria:

   | Coluna | Conteúdo |
   | --- | --- |
   | `data_snapshot` | momento da coleta em UTC, tirado do nome do arquivo |
   | `_source_file` | caminho do JSON de origem no landing |
   | `_ingested_at` | quando a linha entrou na bronze |
   | `_rescued_data` | campos fora do contrato (deve ficar vazia) |
   | `ano`, `mes`, `dia` | partição da coleta |

As tabelas bronze (`interrupcoes_raw`, `contingencia_raw` e `populacao_raw`) são
**append-only** (`delta.appendOnly`): nada é alterado nem apagado. Elas guardam todas as
coletas, e por isso a silver e a gold podem ser reconstruídas a qualquer momento.

### 4.2 Tarefa silver: limpeza, deduplicação e histórico

Código: [silver/main.py](src/copel_emergencias/silver/main.py), [transformacoes.py](src/copel_emergencias/transformacoes.py)

A silver lê a bronze de forma **incremental**: cada tabela silver tem um stream com
checkpoint próprio e processa só as linhas novas da bronze. O processamento de cada lote
é feito com `foreachBatch` e `MERGE`, que é idempotente. Rodar o mesmo lote duas vezes
dá o mesmo resultado.

**Limpeza das ocorrências** (`ocorrencias_limpas`):

1. Abre o array `ocorrencias` da bronze em linhas.
2. Converte `data_inicio` e `previsao_restabelecimento` do fuso da API (UTC−6) para UTC.
3. Descarta os pontos que a API repetiu na mesma coleta.
4. Agrupa os pontos por **localidade** (ocorrência + número sequencial + distrital + base
   + município + bairro), **somando** os consumidores e calculando o centroide das
   coordenadas. A coluna `qtd_pontos` registra quantos pontos foram somados.
5. Gera a `chave_detalhe`, um md5 da localidade, que é a chave do `MERGE`.

**Quarentena.** Linhas sem `id_ocorrencia`, sem `data_inicio` ou com consumidores
negativos não entram na silver. Elas vão para `silver.interrupcoes_quarentena`, com o
motivo da rejeição.

**Tabelas da silver:**

| Tabela | Tipo | Conteúdo | Chave do `MERGE` |
| --- | --- | --- | --- |
| `interrupcoes` | estado atual | 1 linha por localidade com interrupção em andamento | `chave_detalhe` |
| `equipes` | estado atual | 1 linha por equipe de emergência alocada | `cod_equipe` |
| `interrupcoes_historico` | histórico | 1 linha por localidade já vista, com a duração real | `chave_detalhe` |
| `snapshots` | histórico | 1 linha por coleta, com quantas localidades estavam em andamento | `data_snapshot` |
| `contingencia` | histórico | 1 linha por coleta do estágio de contingência | `data_snapshot` |
| `populacao` | referência | 1 linha por município do Paraná | `municipio` |
| `interrupcoes_quarentena` | auditoria | linhas rejeitadas, com o motivo | (só acréscimo) |

**Estado atual × histórico.** As tabelas de estado atual refletem apenas a coleta mais
recente. Se um lote trouxer várias coletas (na primeira carga ou depois de uma falha),
só a última é aplicada. O `MERGE` usa `WHEN NOT MATCHED BY SOURCE DELETE`: o que sumiu da
API (energia restabelecida, equipe liberada) sai da tabela. Um lote mais antigo que o já
gravado é ignorado. As tabelas históricas nunca perdem linhas: a interrupção que sumiu
continua no `interrupcoes_historico`, marcada como encerrada. A
[seção 6](#6-como-a-duração-real-é-calculada) explica esse cálculo.

Ao final, a tarefa avalia as regras de qualidade da silver (veja a
[seção 7](#7-qualidade-de-dados)).

### 4.3 Tarefa gold: visões analíticas

Código: [gold/main.py](src/copel_emergencias/gold/main.py)

A gold é recalculada por completo a cada execução, a partir da silver, nesta ordem:

| Tabela | Conteúdo | Origem |
| --- | --- | --- |
| `eventos` | ocorrências em andamento: 1 linha por ocorrência, juntando as localidades dela | `silver.interrupcoes` |
| `resumo_distrital` | situação atual por distrital, com as equipes alocadas | `gold.eventos` + `silver.equipes` |
| `resumo_municipio` | situação atual por município, com população e coordenadas | `silver.interrupcoes` + `silver.populacao` |
| `historico_eventos` | todas as ocorrências já vistas, com a duração real | `silver.interrupcoes_historico` |
| `indicadores_diarios` | eventos, consumidores e duração por dia de início (horário de Brasília) e distrital | `gold.historico_eventos` |

Cada tabela tem uma definição fixa, com comentário em cada coluna, e é atualizada com
`INSERT OVERWRITE ... BY NAME`. Diferente de `CREATE OR REPLACE`, isso preserva os
comentários, as tags e o histórico de versões Delta. Uma ocorrência só aparece como
encerrada na gold quando **todas** as localidades dela voltaram.

Ao final, a tarefa avalia as regras de qualidade da gold.

## 5. O que os dados da API escondem

Estas descobertas foram verificadas nos dados reais e moldaram o desenho do pipeline:

1. **Fuso UTC−6.** `data_inicio` e `previsao_restabelecimento` chegam no fuso UTC−6, e
   não no horário de Brasília. A prova: a faixa de duração que a própria Copel publica
   (por exemplo, `6h_12h`) só bate com a duração calculada assumindo UTC−6. O pipeline
   converte para UTC. A regra `faixa_duracao_coerente` confere a conversão a cada
   execução e falha a tarefa se a Copel mudar o fuso.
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

## 6. Como a duração real é calculada

A cada lote, a silver faz três passos em `interrupcoes_historico`:

1. registra as coletas do lote em `silver.snapshots`;
2. atualiza cada localidade vista: guarda a primeira e a última coleta em que ela
   apareceu (`primeiro_visto` e `ultimo_visto`), o maior número de consumidores
   afetados e o **menor** início já informado pela Copel;
3. recalcula o encerramento: uma localidade está **encerrada** se existe uma coleta
   depois da última vez em que ela apareceu.

**Exemplo.** O pipeline coletou às 10:00, 10:15, 10:30 e 10:45. Uma localidade apareceu
nas três primeiras coletas e não estava na de 10:45. A Copel informou o início às 09:20.

| Coluna | Valor | Por quê |
| --- | --- | --- |
| `primeiro_visto` | 10:00 | primeira coleta em que apareceu |
| `ultimo_visto` | 10:30 | última coleta em que apareceu |
| `encerrada` | `true` | houve uma coleta (10:45) depois de 10:30 |
| `data_fim_estimada` | 10:45 | primeira coleta em que já não aparecia; o fim real foi entre 10:30 e 10:45 |
| `precisao_fim_min` | 15 | intervalo entre 10:30 e 10:45 |
| `duracao_h` | 1,42 | de 09:20 (início da Copel) até 10:45 |
| `duracao_observada_h` | 0,75 | de 10:00 (primeira coleta) até 10:45 |

- `duracao_h` usa o início informado pela Copel. É a duração mais completa, mas depende
  de um campo que a Copel altera (item 2 da seção anterior).
- `duracao_observada_h` usa só o que o pipeline viu. É um **limite inferior**: subestima
  as interrupções que começaram antes da primeira coleta.
- Se o job ficar parado por uma hora, a próxima coleta acontece uma hora depois, e
  `precisao_fim_min` fica em 60. Os dados não se perdem, mas o fim fica menos preciso.
  Por isso, os indicadores diários calculam a média e o percentil 90 só com as
  interrupções cujo fim é conhecido com até 30 minutos de incerteza.

## 7. Qualidade de dados

Código: [qualidade.py](src/copel_emergencias/qualidade.py)

As tarefas silver e gold terminam avaliando regras de qualidade. Cada regra conta
quantas linhas a violam e pode tolerar um percentual de violações. Há dois níveis de
severidade:

- **erro**: o dado não é confiável. A regra é registrada e **a tarefa falha**, o que
  dispara o e-mail do job;
- **alerta**: algo fora do normal. A regra só é registrada, para acompanhamento.

Todo resultado é gravado em `<catálogo>.monitoramento.qualidade`, com a quantidade de
linhas avaliadas e violadas, o percentual e o momento da verificação.

| Regra | Severidade | O que verifica |
| --- | --- | --- |
| `chave_detalhe_unica` | erro | cada localidade aparece uma única vez no estado atual |
| `consumidores_nao_negativos` | erro | `qtd_consumidores` não é negativo |
| `inicio_nao_no_futuro` | erro | o início não é depois da coleta (indicaria fuso errado) |
| `faixa_duracao_coerente` | erro (tolera 5%) | a duração calculada bate com a faixa publicada pela Copel |
| `historico_chave_unica` | erro | cada localidade aparece uma única vez no histórico |
| `historico_fim_depois_do_inicio` | erro | interrupção encerrada termina depois de começar |
| `gold_eventos_fecha_com_silver` | erro | o total de consumidores da gold é igual ao da silver |
| `gold_eventos_um_por_ocorrencia` | erro | `gold.eventos` tem 1 linha por ocorrência |
| `gold_historico_um_por_ocorrencia` | erro | `gold.historico_eventos` tem 1 linha por ocorrência |
| `coordenadas_no_parana` | alerta (tolera 1%) | as coordenadas estão dentro do Paraná |
| `municipios_com_populacao` | alerta | todo município com interrupção existe na base de população |
| `api_sem_campos_novos` | alerta | a última coleta não trouxe campos fora do contrato |
| `contingencia_sem_campos_novos` | alerta | idem, para a contingência |
| `snapshot_com_ocorrencias` | alerta | a última coleta trouxe ocorrências |
| `api_sem_pontos_repetidos` | alerta | a API não repetiu pontos na última coleta |
| `historico_em_andamento_igual_estado_atual` | alerta | o histórico e o estado atual concordam |
| `quarentena_vazia` | alerta | nenhuma linha da última coleta foi para a quarentena |

O que fazer quando cada regra falha está em [docs/operacao.md](docs/operacao.md).

## 8. Orquestração, alertas e manutenção

Tudo é declarado no bundle, em [resources/](resources/), e publicado junto com o
código.

**Job `copel_emergencias`** ([copel_emergencias.job.yml](resources/copel_emergencias.job.yml))

- Roda a cada 15 minutos (`0 0/15 * * * ?`, fuso `America/Sao_Paulo`), em computação
  serverless.
- Uma execução por vez, sem fila: se a anterior ainda estiver rodando, a nova é pulada.
- Cada tarefa tenta de novo até 2 vezes, com 1 minuto de intervalo, antes de falhar.
- Limites de tempo: 10 min para a bronze, 15 min para a silver, 10 min para a gold e
  30 min para a execução inteira.
- Envia e-mail quando falha e quando passa de 10 minutos (o normal é cerca de 2 minutos).
- Se uma tarefa falha, as seguintes não rodam. Como a silver e a gold são incrementais e
  idempotentes, a próxima execução retoma de onde parou.

**Job `copel_manutencao`** ([copel_manutencao.job.yml](resources/copel_manutencao.job.yml))

- Roda aos domingos, às 03:00.
- Apaga do landing as pastas de dia com mais de 90 dias, mas só se já foram ingeridas na
  bronze. Também remove arquivos `.tmp` esquecidos por gravações interrompidas.

**Alertas SQL** ([copel_alertas.yml](resources/copel_alertas.yml))

| Alerta | Quando avalia | Dispara se |
| --- | --- | --- |
| `COPEL: dados desatualizados` | de hora em hora | a última coleta tem mais de 60 minutos. Repete a cada 6 h enquanto continuar parado e avisa quando normalizar. |
| `COPEL: alertas de qualidade de dados (24h)` | todo dia, às 08:00 | alguma regra falhou nas últimas 24 horas |

O primeiro alerta funciona mesmo quando o job nem chega a rodar, por exemplo se o
agendamento for pausado por engano.

## 9. Tabelas e consultas de exemplo

As tabelas e todas as colunas estão descritas em
[docs/dicionario_dados.md](docs/dicionario_dados.md). As mesmas descrições estão
gravadas no Unity Catalog e aparecem no **Catalog Explorer**.

Alguns termos usados nas tabelas:

| Termo | Significado |
| --- | --- |
| **ocorrência** | um evento da Copel (`id_ocorrencia`). Pode atingir vários municípios e bairros. |
| **localidade** | uma ocorrência em um bairro de um município. É o grão da silver. |
| **coleta** ou **snapshot** | cada download da API, a cada 15 minutos (`data_snapshot`). |
| **distrital** | região de atendimento da Copel (por exemplo, DNRT = Londrina). |
| **consumidores** | unidades consumidoras (contas de luz), não pessoas. |

Consultas para rodar no SQL Editor. Os exemplos usam o catálogo `copel`; em
desenvolvimento, troque por `copel_dev`.

```sql
-- Quando foi a última coleta?
SELECT max(data_snapshot) AS ultima_coleta_utc FROM copel.silver.snapshots;

-- Consumidores sem energia agora, por distrital
SELECT distrital, eventos, consumidores_afetados, equipes, duracao_maxima_h
FROM copel.gold.resumo_distrital
ORDER BY consumidores_afetados DESC;

-- Os 10 municípios mais atingidos agora
SELECT municipio, distrital, eventos, consumidores_afetados, populacao
FROM copel.gold.resumo_municipio
ORDER BY consumidores_afetados DESC
LIMIT 10;

-- Duração real das interrupções nos últimos 7 dias
SELECT dia, distrital, eventos, eventos_encerrados, duracao_media_h, duracao_p90_h, eventos_acima_24h
FROM copel.gold.indicadores_diarios
WHERE dia >= current_date() - 7
ORDER BY dia DESC, eventos DESC;

-- Regras de qualidade que falharam nas últimas 24 horas
SELECT regra, severidade, tabela, linhas_violadas, percentual_violado, executado_em
FROM copel.monitoramento.qualidade
WHERE NOT aprovada AND executado_em >= current_timestamp() - INTERVAL 24 HOURS
ORDER BY executado_em DESC;
```

Todos os horários estão em **UTC**, exceto as colunas que terminam em `_brasilia` e a
coluna `dia`.

## 10. Visualização

- **Dashboard AI/BI** "COPEL: interrupções de energia no Paraná", publicado pelo bundle,
  com três páginas:
  - *Agora*: indicadores, situação por distrital e municípios mais atingidos;
  - *Histórico*: eventos por dia, duração real por distrital e estágio de contingência;
  - *Qualidade dos dados*: resultado das regras nos últimos 7 dias.

  Quem abre o dashboard consulta com as próprias permissões no Unity Catalog.
- **Notebook** [notebooks/graficos_copel.py](notebooks/graficos_copel.py), com gráficos
  Plotly sobre a gold e filtros de catálogo e distrital. Mostra os indicadores da última
  coleta, os consumidores por distrital, os municípios mais atingidos, o mapa, a duração
  e o tipo dos eventos, o estágio de contingência e o histórico de duração real.

## 11. Governança e segurança

**Documentação no catálogo.** Cada schema, tabela e coluna tem descrição (`COMMENT`) no
Unity Catalog. Toda tabela recebe as tags `projeto`, `camada`, `fonte` e `atualizacao`,
que permitem filtrar as tabelas do projeto no Catalog Explorer.

**Versão de schema e migração.** Toda tabela tem a propriedade `copel.versao_schema`.
Quando o layout muda, a tarefa bronze renomeia as tabelas da versão antiga para
`<tabela>_v<versão>_backup` e as novas são reconstruídas a partir dos dados guardados.
Os checkpoints dos streams também ficam numa pasta por versão, então a nova silver é
construída do zero. Nada é apagado automaticamente. O passo a passo está em
[docs/operacao.md](docs/operacao.md#migração-de-schema-e-backups).

**Credenciais fora do repositório.**

- Host, tokens e senhas não ficam no repositório. A CLI usa o perfil de
  `~/.databrickscfg` ou variáveis de ambiente, e o CI usa OAuth M2M com os secrets do
  GitHub.
- O e-mail dos alertas não tem valor padrão: no dev é o e-mail de quem faz o deploy; em
  produção vem de um secret.
- O `.gitignore` bloqueia `.env`, `.databrickscfg`, chaves (`*.pem`, `*.key`…) e arquivos
  de credenciais.

**Produção com service principal.** Em produção, o job roda como o service principal
`copel-emergencias-cicd`, com permissões mínimas no catálogo `copel`. Assim, ele não
depende de uma conta pessoal e não para se alguém trocar a senha ou sair do projeto.

## 12. Ambientes e CI/CD

| | dev | prod |
| --- | --- | --- |
| Catálogo | `copel_dev` | `copel` |
| Como é implantado | da máquina do desenvolvedor: `databricks bundle deploy -t dev` | pelo GitHub Actions, quando há merge na `main`, com aprovação manual |
| Quem executa o job | o próprio desenvolvedor | o service principal |
| Agendamento e alertas | pausados | ativos |
| Nome do job | `[dev <usuário>] copel_emergencias` | `copel_emergencias` |

**Workflows do GitHub Actions** ([.github/workflows/](.github/workflows/))

| Workflow | Quando roda | O que faz |
| --- | --- | --- |
| `ci.yml` | push em qualquer branch (exceto `main`) e pull requests | lint com ruff, testes com Spark local e `bundle validate -t prod` |
| `deploy-prod.yml` | merge na `main` ou acionamento manual | roda o CI e, se passar, espera a aprovação do ambiente `production` e faz `bundle deploy -t prod` |

A configuração única (permissões, secrets, proteção da branch) está em
[docs/cicd.md](docs/cicd.md).

## 13. Estrutura do repositório

```
databricks.yml                         # bundle: artefato wheel, variáveis, targets dev e prod
pyproject.toml                         # pacote Python, pontos de entrada e ferramentas
resources/
  copel_emergencias.job.yml            # job bronze -> silver -> gold (serverless, a cada 15 min)
  copel_manutencao.job.yml             # retenção semanal do volume landing
  copel_alertas.yml                    # alertas SQL: dados atrasados e regras de qualidade
  copel_dashboard.yml                  # dashboard AI/BI
src/copel_emergencias/                 # pacote Python (vira um .whl no deploy)
  config.py                            # catálogo, caminhos e nomes de tabelas
  log.py                               # log padronizado: <UTC> | NÍVEL | módulo | mensagem
  api.py                               # coleta: novas tentativas, validação do contrato, escrita atômica
  esquemas.py                          # contrato das fontes (schemas explícitos) e versão do schema
  transformacoes.py                    # regras de negócio puras (testadas localmente)
  qualidade.py                         # regras de qualidade (erro x alerta)
  migracoes.py                         # versão de schema e backup das tabelas antigas
  governanca.py                        # tags e descrições no Unity Catalog
  bronze/ silver/ gold/ manutencao/    # main.py de cada tarefa (pontos de entrada do wheel)
src/dashboards/copel_interrupcoes.lvdash.json   # definição do dashboard
notebooks/graficos_copel.py            # gráficos Plotly sobre a gold
notebooks/exploracao/                  # notebooks originais (exploração; não vão para o Databricks)
tests/                                 # pytest com PySpark local
.github/workflows/                     # CI e deploy em produção
docs/                                  # dicionário de dados, operação e CI/CD
```

O projeto começou como três notebooks de exploração (ingestão, silver e gold), que estão
preservados em `notebooks/exploracao/`. O pipeline atual é o código de `src/`.

## 14. Como rodar

### Pré-requisitos

- Workspace Databricks com Unity Catalog e computação serverless.
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) autenticada (testado com a
  v1.30; versões antigas não conhecem os recursos `alerts` e `dashboards` do bundle). O
  host fica só no seu `~/.databrickscfg`, nunca no repositório:

  ```
  databricks auth login --host https://<seu-workspace>.cloud.databricks.com
  ```

- [uv](https://docs.astral.sh/uv/), usado para gerar o wheel e rodar os testes. O
  `.python-version` fixa o Python 3.12, porque o PySpark 3.5 dos testes não funciona no
  Python 3.14.
- Java 8 ou mais recente, para o PySpark local dos testes.
- Os catálogos `copel_dev` (dev) e `copel` (prod) precisam existir. Schemas, volumes e
  tabelas são criados pela própria tarefa bronze.

### Desenvolvimento

```
uv sync                                  # cria o ambiente local
uv run ruff check . && uv run pytest     # lint e testes
databricks bundle validate               # confere a configuração do bundle
databricks bundle deploy -t dev          # publica o job "[dev <usuário>] copel_emergencias"
databricks bundle run copel_emergencias -t dev   # executa uma vez
```

No target `dev`, tudo grava no catálogo `copel_dev`, o agendamento e os alertas ficam
pausados e os e-mails vão para quem fez o deploy. Os arquivos do projeto ficam na sua
pasta do workspace, em `.bundle/copel_emergencias/dev/files`.

### Produção

O deploy em produção é feito pelo GitHub Actions quando há merge na `main`, com
aprovação do ambiente `production`, e roda com o service principal. O passo a passo
está em [docs/cicd.md](docs/cicd.md).

## 15. Testes

Os testes ficam em [tests/](tests/) e rodam com PySpark local, sem precisar do
Databricks. Isso é possível porque as regras de negócio estão em funções puras
(`DataFrame → DataFrame`), separadas da leitura e da gravação.

| Arquivo | O que cobre |
| --- | --- |
| `test_api.py` | caminho particionado do snapshot, gravação de todas as fontes, população uma vez por dia, contrato quebrado não grava nada, novas tentativas |
| `test_config.py` | caminhos derivados do catálogo e parâmetro obrigatório |
| `test_transformacoes.py` | data da coleta pelo nome do arquivo, soma dos pontos por localidade, ponto repetido conta uma vez, chave estável quando a Copel muda o início, estado atual só com a última coleta, conversão de fuso da contingência, DDL da bronze segue o contrato |
| `test_historico.py` | primeira e última coleta, menor início informado, encerramento na coleta seguinte, precisão quando uma coleta falha |
| `test_qualidade.py` | conversão de UTC−6, regra de faixa de duração (aprova e detecta fuso errado), início no futuro, chave duplicada, alerta não falha o job, quarentena |
| `test_manutencao.py` | retenção apaga só o que passou do prazo e nunca o que ainda não foi ingerido |

O CI roda os testes e o lint a cada push e pull request.

## 16. Decisões de projeto

| Decisão | Motivo |
| --- | --- |
| Código em pacote wheel, e não em notebooks | permite testes automáticos, versão por deploy e revisão por pull request |
| Guardar o JSON original no landing | permite reprocessar tudo se uma regra mudar ou um erro for descoberto |
| Schema explícito no Auto Loader | o tipo das colunas não muda sozinho; campos novos vão para `_rescued_data` e geram alerta |
| `availableNow` em vez de stream contínuo | processa o que há de novo e desliga; não deixa computação ligada entre as coletas |
| Bronze append-only | o histórico bruto nunca é alterado |
| `MERGE` idempotente na silver | uma execução repetida ou retomada depois de falha não duplica dados |
| Chave sem `data_inicio` | a Copel muda esse campo entre coletas; com ele na chave, a mesma interrupção viraria várias |
| `INSERT OVERWRITE` com DDL fixa na gold | preserva comentários, tags e histórico Delta, diferente de `CREATE OR REPLACE` |
| Regras de qualidade com dois níveis | erro barra dado errado; alerta avisa sem parar o pipeline por algo esperado |
| Migração por renomeação para backup | mudar o layout nunca apaga dado |
| Service principal em produção | o job não depende da conta de uma pessoa |
| Computação serverless | sem cluster para configurar nem manter ligado |

## 17. Limitações conhecidas

- A duração real tem incerteza igual ao intervalo entre coletas (cerca de 15 min). Se o
  job ficar parado, o fim de quem sumiu nesse período fica impreciso, e
  `precisao_fim_min` mostra isso.
- O início informado pela Copel não é confiável (item 2 da seção 5). Para comparações,
  prefira `duracao_observada_h`, que é um limite inferior.
- Interrupções que começam e terminam entre duas coletas não são vistas.
- O estágio de contingência (`silver.contingencia`) vem de outra fonte da API. Os totais
  dele não batem exatamente com a soma do mapa de interrupções.
- A população é de habitantes, não de unidades consumidoras.
- O custo cresce com a frequência: são 96 execuções por dia. Aumentar o intervalo reduz o
  custo, mas também a precisão da duração real.

## 18. Documentação complementar

| Documento | Conteúdo |
| --- | --- |
| [docs/dicionario_dados.md](docs/dicionario_dados.md) | todas as tabelas e colunas, com tipo e descrição |
| [docs/operacao.md](docs/operacao.md) | o que fazer quando chega um alerta, reprocessamento, migração, retenção e custo |
| [docs/cicd.md](docs/cicd.md) | configuração do GitHub Actions, do service principal e o primeiro deploy em produção |
