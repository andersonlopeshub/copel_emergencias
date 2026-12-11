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
*.ipynb                            # notebooks originais (exploração e relatório)
```

## Pré-requisitos

- Workspace Databricks com Unity Catalog e o catálogo `copel` criado
  (os schemas `bronze`, `silver`, `gold` e os volumes `landing` e `checkpoints`
  são criados pelo `bronze/main.py` se não existirem).
- Databricks CLI autenticada:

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
