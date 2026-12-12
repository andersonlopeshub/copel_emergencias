# Operação do pipeline

Guia para quem acompanha o pipeline em produção: o que roda, quais avisos podem
chegar e o que fazer em cada caso. Nos exemplos o catálogo é `copel`; em
desenvolvimento, use `copel_dev`.

## O que roda e quando

| Recurso | Quando | O que faz |
| --- | --- | --- |
| job `copel_emergencias` | a cada 15 min | bronze → silver → gold. Cada tarefa tenta de novo até 2 vezes, com 1 min de intervalo. |
| job `copel_manutencao` | domingo, 03:00 | apaga do landing os JSON com mais de 90 dias que já estão na bronze |
| alerta `copel_dados_desatualizados` | a cada hora | avisa se a última coleta tem mais de 60 min |
| alerta `copel_qualidade_alertas` | todo dia, 08:00 | avisa se alguma regra de qualidade falhou nas últimas 24 h |
| dashboard "COPEL: interrupções de energia no Paraná" | quando alguém abre | lê a gold e o `monitoramento.qualidade` |

Os horários seguem `America/Sao_Paulo`. O job principal não enfileira execuções
(`max_concurrent_runs: 1`): se uma execução atrasar, a próxima é pulada, sem
acumular fila.

## Avisos por e-mail

### Falha do job

Abra a execução em **Jobs & Pipelines → copel_emergencias** e veja qual tarefa falhou.
O log de cada tarefa tem o formato `<UTC> | NÍVEL | módulo | mensagem`.

| Onde falhou | Causa provável | O que fazer |
| --- | --- | --- |
| bronze, `ErroContratoAPI` | a API mudou de formato (campo obrigatório sumiu ou mudou de tipo) | Nada foi gravado no landing. Compare o JSON atual com `esquemas.py`, ajuste o contrato e a silver, e publique uma nova versão. |
| bronze, erro HTTP ou timeout | API da Copel fora do ar | As tentativas automáticas já rodaram. Se for passageiro, a próxima execução coleta normalmente. |
| silver ou gold, `ErroQualidade` | uma regra de severidade **erro** foi violada | Veja a regra no log ou na consulta abaixo, e siga a tabela de regras. |
| qualquer tarefa, permissão negada | o service principal perdeu algum `GRANT` | Refaça as permissões de [cicd.md](cicd.md). |

Se uma tarefa falha, as seguintes não rodam. Como a silver e a gold são incrementais
e idempotentes, a próxima execução retoma de onde parou.

### Execução lenta (mais de 10 min)

Normalmente a execução leva poucos minutos. Se o aviso se repetir, procure:

- uma coleta muito grande, por exemplo durante um temporal com muitas ocorrências;
- lentidão da API.

O limite fica em `health.rules` em `resources/copel_emergencias.job.yml`.

### Dados desatualizados

O job está pausado, falhando ou sendo pulado. Verifique, nesta ordem:

1. Se o agendamento está ativo.
2. Se as últimas execuções falharam.
3. Se a API responde.

Enquanto o job fica parado, as localidades que somem nesse período ficam com um
`precisao_fim_min` maior. Os dados não se perdem, mas a duração real fica menos
precisa.

### Regras de qualidade

Para ver o que falhou:

```sql
SELECT regra, severidade, tabela, linhas_violadas, percentual_violado, executado_em
FROM copel.monitoramento.qualidade
WHERE NOT aprovada AND executado_em >= current_timestamp() - INTERVAL 24 HOURS
ORDER BY executado_em DESC;
```

| Regra | Severidade | Se falhar |
| --- | --- | --- |
| `chave_detalhe_unica`, `historico_chave_unica` | erro | Bug de deduplicação. Investigue antes de reprocessar. |
| `consumidores_nao_negativos` | erro | A quarentena deveria ter barrado a linha. Verifique `separar_quarentena`. |
| `inicio_nao_no_futuro`, `faixa_duracao_coerente` | erro | A Copel provavelmente mudou o fuso dos horários. Confira `FUSO_API` em `transformacoes.py`. |
| `historico_fim_depois_do_inicio` | erro | Fim estimado antes do início: confira `calcular_encerramento`. |
| `gold_eventos_fecha_com_silver`, `gold_*_um_por_ocorrencia` | erro | A gold não bate com a silver: confira a consulta da tabela em `gold/main.py`. |
| `api_sem_campos_novos`, `contingencia_sem_campos_novos` | alerta | A API ganhou campos. Eles estão em `_rescued_data` na bronze. Avalie se valem entrar no contrato. |
| `api_sem_pontos_repetidos` | alerta | A API repetiu linhas. A silver já trata; só fica registrado. |
| `snapshot_com_ocorrencias` | alerta | Coleta sem nenhuma ocorrência. Pode ser real (dia calmo) ou falha da API. |
| `coordenadas_no_parana` | alerta | Coordenadas fora do Paraná, acima de 1% das linhas. |
| `municipios_com_populacao` | alerta | Município sem população: provavelmente a grafia do nome difere entre as fontes. |
| `historico_em_andamento_igual_estado_atual` | alerta | Histórico e estado atual divergem. Normalmente se corrige na próxima execução. |
| `quarentena_vazia` | alerta | Há linhas na quarentena: veja abaixo. |

## Quarentena

```sql
SELECT motivo, count(*) AS linhas, max(data_snapshot) AS ultima
FROM copel.silver.interrupcoes_quarentena
GROUP BY motivo;
```

As linhas da quarentena não entram na silver. A tabela só recebe inserções; ela serve
para investigar o problema e, se ele vier da API, para levar o caso à Copel.

## Reprocessamento

A bronze guarda todas as coletas, então a silver e a gold podem ser reconstruídas a
partir dela.

- **Gold**: basta rodar a tarefa `gold` de novo, porque ela recalcula tudo.
- **Silver**: o progresso fica nos checkpoints em
  `/Volumes/<catálogo>/bronze/checkpoints/v2/silver/<tabela>`. Para reconstruir:
  1. pause o agendamento;
  2. **renomeie** as tabelas silver atuais para um backup
     (`ALTER TABLE ... RENAME TO ..._backup_<data>`), sem apagar;
  3. remova a pasta de checkpoint correspondente;
  4. rode o job: a silver é recriada lendo toda a bronze;
  5. compare com o backup e só então decida o que fazer com ele;
  6. reative o agendamento.

Em produção, não apague tabelas nem checkpoints sem um backup.

## Migração de schema e backups

Cada tabela tem a propriedade `copel.versao_schema`. Quando o layout muda:

1. Aumente `VERSAO_SCHEMA` em `esquemas.py` e inclua as tabelas afetadas em
   `TABELAS_VERSIONADAS` (`migracoes.py`).
2. Depois do deploy, na primeira execução do job, a tarefa bronze renomeia as tabelas
   da versão antiga para `<tabela>_v<versão antiga>_backup` (com a data no fim, se esse
   nome já existir) e cria as novas. As tabelas dos notebooks originais, que não têm a
   propriedade, viram `_v1_backup`.
3. Os checkpoints acompanham a versão (`checkpoints/v2/`, `v3/`…), então a nova
   silver é construída do zero a partir da bronze.

Os backups não são apagados automaticamente. Depois de conferir a nova versão, eles
podem ser removidos manualmente, com `DROP TABLE`.

Na primeira migração, o service principal precisa de `MANAGE` no catálogo para
renomear tabelas. Retire essa permissão depois (veja [cicd.md](cicd.md)).

## Retenção

- **Landing**: 90 dias. A pasta de um dia só é apagada se for mais antiga que a última
  coleta já ingerida na bronze. Arquivos `.tmp` esquecidos por uma falha também são
  removidos. Para mudar a retenção, altere `--dias-retencao` em
  `resources/copel_manutencao.job.yml`.
- **Tabelas Delta**: são tabelas gerenciadas do Unity Catalog. Se a otimização preditiva
  estiver ativa na conta, `OPTIMIZE` e `VACUUM` rodam sozinhos; caso contrário, agende
  esses comandos.

## Custo

O job principal roda 96 vezes por dia em serverless, e esse é o maior custo do
projeto. Para reduzir:

- aumente o intervalo em `quartz_cron_expression` (por exemplo, 30 min). A duração real
  perde precisão na mesma proporção;
- pause o agendamento quando o projeto não estiver em uso
  (`schedule.pause_status: PAUSED`).

Os alertas e o dashboard usam o SQL warehouse serverless, que desliga sozinho quando
fica ocioso.
