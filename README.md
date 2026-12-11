# copel_emergencias
Projeto 1 - Engenheiro de dados Pleno

Pipeline medallion das interrupções de energia da Copel (Paraná), a partir do painel
público de emergências (`https://cdn.copel.com/aneel-informacoes`), empacotado como
Databricks Asset Bundle.

## Estrutura

```
databricks.yml                     # definição do bundle (targets dev e prod)
resources/copel_emergencias.job.yml  # job bronze -> silver -> gold (serverless, a cada 15 min)
src/bronze/main.py                 # API -> landing (volume) -> copel.bronze.*_raw + eventos
src/silver/main.py                 # Auto Loader + MERGE -> copel.silver.*
src/gold/main.py                   # agregações -> copel.gold.*
notebooks/graficos_copel.py        # notebook de gráficos (plotly) sobre as tabelas gold
*.ipynb                            # notebooks originais (exploração e relatório)
```

## Gráficos

O notebook `notebooks/graficos_copel.py` é enviado ao workspace no `bundle deploy`
(pasta `.bundle/copel_emergencias/<target>/files/notebooks`). Ele instala o plotly
com `%pip`, tem filtros de catálogo e de região (distrital) e mostra indicadores,
consumidores e equipes por distrital, municípios mais atingidos, mapa, duração e
tipo dos eventos e o histórico do estágio de contingência.

## Segurança

- Host do workspace, tokens e senhas **não** ficam no repositório: a CLI usa o perfil
  de `~/.databrickscfg` (criado por `databricks auth login`) ou as variáveis
  `DATABRICKS_HOST`/`DATABRICKS_TOKEN`.
- O `.gitignore` bloqueia `.env`, `.databrickscfg`, chaves (`*.pem`, `*.key`) e
  arquivos de credenciais.
- No target `prod`, só o usuário que fez o deploy tem acesso ao job (`CAN_MANAGE`).

## Pré-requisitos

- Workspace Databricks com Unity Catalog e o catálogo `copel` criado
  (os schemas `bronze`, `silver`, `gold` e os volumes `landing` e `checkpoints`
  são criados pelo `bronze/main.py` se não existirem).
- Databricks CLI autenticada (o host fica só no seu `~/.databrickscfg`, fora do repo):

```
databricks auth login --host https://<seu-workspace>.cloud.databricks.com
```

## Deploy e execução

```
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run copel_emergencias -t dev
```

- `dev`: o job fica com o prefixo `[dev <usuário>]` e o agendamento pausado.
- `prod`: `databricks bundle deploy -t prod` ativa o agendamento a cada 15 minutos.
- Outro catálogo: `databricks bundle deploy -t dev --var catalog=<catalogo>`.
