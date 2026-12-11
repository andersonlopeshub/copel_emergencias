# Dicionário de dados

O catálogo é `copel` em produção e `copel_dev` em desenvolvimento. Todos os horários
estão em **UTC**, exceto as colunas que terminam em `_brasilia` e a coluna `dia`.
As mesmas descrições estão gravadas como `COMMENT` nas tabelas e colunas do Unity
Catalog, e aparecem no Catalog Explorer.

Toda tabela tem a propriedade `copel.versao_schema` e as tags `projeto`, `camada`,
`fonte` e `atualizacao`. Tabelas de uma versão anterior são renomeadas para
`*_v<versão>_backup` (veja [operacao.md](operacao.md#migração-de-schema-e-backups)).

## Chaves e conceitos

| Termo | Significado |
| --- | --- |
| **ocorrência** (`id_ocorrencia`) | um evento da Copel. Pode atingir vários municípios e bairros. |
| **localidade** | ocorrência + distrital + base (`bsc`) + município + bairro. É o grão da silver. |
| **ponto** | uma linha da API. A mesma localidade pode ter vários pontos, que são somados. |
| `chave_detalhe` | md5 da localidade: a chave do `MERGE` nas tabelas silver de interrupções. |
| **coleta** (`data_snapshot`) | o momento em que o pipeline baixou a API, a cada 15 min. |
| **encerrada** | a localidade (ou a ocorrência inteira) deixou de aparecer na API. |
| **distrital** | região de atendimento da Copel (ex.: DNRT = Londrina). |
| **consumidores** | unidades consumidoras (contas de luz), não pessoas. |

## landing (volume)

`/Volumes/<catálogo>/bronze/landing/interrupcoes/fonte=<fonte>/ano=/mes=/dia=/snapshot=<UTC>.json`

Contém o JSON original de cada fonte, sem alteração. As fontes são `mapa_poligonos_data`
(interrupções e equipes), `contingencia_copel` e `validador_populacao` (baixada uma vez
por dia). Os arquivos com mais de 90 dias, que já estão na bronze, são apagados pelo job
de manutenção.

## bronze

| Tabela | Fonte | Grão |
| --- | --- | --- |
| `interrupcoes_raw` | `mapa_poligonos_data` | 1 linha por coleta (arrays de ocorrências e equipes) |
| `contingencia_raw` | `contingencia_copel` | 1 linha por coleta |
| `populacao_raw` | `validador_populacao` | 1 linha por coleta diária |

As colunas são os campos do contrato da API (`esquemas.py`) mais as colunas de auditoria:

| Coluna | Descrição |
| --- | --- |
| `_rescued_data` | campos que não estavam no contrato (indica mudança na API) |
| `data_snapshot` | momento da coleta, tirado do nome do arquivo |
| `_source_file` | caminho do JSON no landing |
| `_ingested_at` | quando a bronze leu o arquivo |
| `ano`, `mes`, `dia` | partição da coleta |

As tabelas são append-only (`delta.appendOnly`): nada é alterado nem apagado.

## silver

### `interrupcoes`: estado atual

Uma linha por localidade com interrupção **em andamento** na coleta mais recente. Uma
localidade que some da API é apagada desta tabela, mas continua no histórico.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `chave_detalhe` | string | chave da localidade (md5) |
| `id_ocorrencia`, `numero_sequencial` | string | identificação da ocorrência na Copel |
| `distrital`, `bsc`, `municipio`, `bairro` | string | onde é a interrupção |
| `latitude`, `longitude` | double | média dos pontos da localidade |
| `tipo_principal` | string | EMERGENCIA ou INTERRUPCAO |
| `tipo_interrupcao` | string | PROGRAMADA ou NAO_PROGRAMADA |
| `tipo_evento`, `eh_programada` | string, boolean | classificação informada pela Copel |
| `faixa_duracao` | string | faixa publicada pela Copel (ex.: `6h_12h`) |
| `data_inicio` | timestamp | início informado nesta coleta, convertido de UTC−6. **Muda entre coletas.** |
| `previsao_restabelecimento` | timestamp | previsão de volta da energia, quando informada |
| `status_equipe`, `equipe_id`, `tem_nds` | string, string, boolean | andamento do atendimento |
| `qtd_consumidores` | bigint | consumidores afetados (soma dos pontos) |
| `qtd_pontos` | bigint | quantos pontos a API publicou para a localidade |
| `data_snapshot`, `_source_file`, `_ingested_at` | | auditoria |

### `interrupcoes_historico`: todas as interrupções já vistas

Uma linha por localidade, desde a primeira coleta. Esta é a base da duração real.

| Coluna | Descrição |
| --- | --- |
| *(mesmas colunas de `interrupcoes`)* | valores da última coleta em que a localidade apareceu |
| `data_inicio` | o **menor** início já informado pela Copel |
| `primeiro_visto`, `ultimo_visto` | primeira e última coleta em que apareceu |
| `max_consumidores` | maior número de consumidores afetados já visto |
| `encerrada` | `true` quando sumiu da API |
| `data_fim_estimada` | primeira coleta em que já não aparecia. O fim real é anterior ou igual a ela. |
| `duracao_h` | do `data_inicio` até o fim estimado (ou até a última coleta, se em andamento) |
| `duracao_observada_h` | de `primeiro_visto` até o fim estimado. É um limite inferior e não depende do início da Copel. |
| `precisao_fim_min` | incerteza do fim, em minutos (intervalo entre as duas coletas) |

### `interrupcoes_quarentena`

Tem as mesmas colunas de `interrupcoes`, mais `motivo`. Guarda as linhas rejeitadas, que
não entram na silver. Os motivos possíveis, separados por vírgula, são:

- `id_ocorrencia_nulo`
- `data_inicio_invalida`
- `consumidores_negativos`

### Demais tabelas silver

| Tabela | Grão | Colunas principais |
| --- | --- | --- |
| `equipes` | 1 linha por equipe alocada (estado atual) | `cod_equipe` (chave), `distrital`, `bsc`, `municipio`, `municipios`, `compartilhada` |
| `contingencia` | 1 linha por coleta (histórico completo) | `nivel` (branco → marrom), `percentual`, `consumidores`, `emergencias`, `equipes`, `equipes_disponiveis`, `chi_acumulado`, `atualizacao_utc` |
| `populacao` | 1 linha por município do Paraná | `municipio` (chave), `populacao` (habitantes), `lat`, `lon` |
| `snapshots` | 1 linha por coleta | `data_snapshot`, `qtd_localidades`. Serve para saber quando cada interrupção sumiu. |

## gold

Estas tabelas são recalculadas por completo a cada execução, a partir da silver.

### `eventos`: ocorrências em andamento

Uma linha por ocorrência, juntando as localidades dela.

| Coluna | Descrição |
| --- | --- |
| `id_ocorrencia`, `numero_sequencial`, `distrital`, `bsc` | identificação |
| `municipios`, `bairros` | arrays com os lugares atingidos |
| `qtd_localidades`, `qtd_consumidores` | tamanho do evento |
| `tipo_principal`, `tipo_interrupcao`, `tipo_evento`, `eh_programada`, `faixa_duracao` | classificação |
| `data_inicio`, `data_inicio_brasilia`, `previsao_restabelecimento` | horários |
| `status_equipe` | andamentos das localidades (array) |
| `latitude`, `longitude` | centroide das localidades |
| `duracao_decorrida_h` | horas desde o início até a última coleta |
| `duracao_prevista_h` | horas do início até a previsão, quando informada |
| `data_snapshot` | coleta de referência |

### `historico_eventos`: ocorrências com duração real

Uma linha por ocorrência já vista. A ocorrência só fica encerrada quando **todas** as
localidades dela voltaram.

Colunas: `id_ocorrencia`, `distrital`, `municipios`, `bairros`, `localidades`,
`consumidores_afetados` (maior valor por localidade), `tipo_principal`,
`eh_programada`, `data_inicio`, `data_inicio_brasilia`, `primeiro_visto`,
`ultimo_visto`, `encerrada`, `data_fim_estimada`, `duracao_h`,
`duracao_observada_h` e `precisao_fim_min`.

### `indicadores_diarios`

Uma linha por **dia de início** (horário de Brasília) e distrital.

| Coluna | Descrição |
| --- | --- |
| `eventos`, `eventos_encerrados`, `eventos_em_andamento` | contagem de ocorrências |
| `consumidores_afetados` | soma dos consumidores |
| `duracao_media_h`, `duracao_p90_h` | média e percentil 90 das encerradas com fim conhecido em até 30 min |
| `duracao_observada_media_h` | média da duração observada (limite inferior) |
| `eventos_acima_24h` | ocorrências com mais de 24 h |

### `resumo_distrital` e `resumo_municipio`: estado atual

- **`resumo_distrital`**, por distrital: `eventos`, `localidades`, `municipios`,
  `consumidores_afetados`, `duracao_media_h`, `duracao_maxima_h`, `eventos_acima_24h`,
  `duracao_prevista_media_h` e `equipes`.
- **`resumo_municipio`**, por município: `distrital`, `eventos`, `localidades`,
  `consumidores_afetados`, `duracao_maxima_h`, `populacao` (habitantes), `lat` e `lon`.

## monitoramento

### `qualidade`

Uma linha por regra avaliada em cada execução.

| Coluna | Descrição |
| --- | --- |
| `camada`, `tabela`, `regra`, `descricao` | o que foi verificado |
| `severidade` | `erro` (falha a tarefa) ou `alerta` (só registra) |
| `linhas_avaliadas`, `linhas_violadas`, `percentual_violado` | resultado |
| `limite_percentual` | percentual de violações tolerado |
| `aprovada` | `percentual_violado <= limite_percentual` |
| `executado_em` | momento da verificação |

Exemplo: as regras que falharam nas últimas 24 horas.

```sql
SELECT regra, severidade, tabela, linhas_violadas, percentual_violado, executado_em
FROM copel.monitoramento.qualidade
WHERE NOT aprovada AND executado_em >= current_timestamp() - INTERVAL 24 HOURS
ORDER BY executado_em DESC;
```
