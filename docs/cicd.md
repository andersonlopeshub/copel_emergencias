# CI/CD: testes automáticos e deploy em produção

## Como funciona

```mermaid
flowchart LR
    A[push / pull request] --> B[CI: ruff + pytest]
    B --> C[validate do bundle]
    D[merge na main] --> E[CI completo]
    E --> F{aprovação do ambiente production}
    F --> G[databricks bundle deploy -t prod]
```

| Workflow | Quando roda | O que faz |
| --- | --- | --- |
| `.github/workflows/ci.yml` | push em qualquer branch (exceto main) e pull requests | lint, testes com Spark local, `bundle validate -t prod` |
| `.github/workflows/deploy-prod.yml` | push na `main` (merge de PR) ou manual | roda o CI e, se passar, `bundle deploy -t prod` |

- **dev** (`copel_dev`) continua sendo implantado da sua máquina: `databricks bundle deploy -t dev`.
- **prod** (`copel`) só é implantado pelo GitHub Actions, autenticado como a service principal
  `copel-emergencias-cicd`. O job de produção também roda com ela (`run_as`), não com uma conta pessoal.

## Configuração (uma vez)

### 1. Permissões da service principal no Databricks

A service principal `copel-emergencias-cicd` já existe no workspace (Settings → Identity and
access → Service principals). Falta conceder acesso ao catálogo de produção e ao SQL warehouse.
Rode no SQL Editor, como dono do catálogo, trocando `<APPLICATION_ID>` pelo Application ID dela:

```sql
-- Ler e gravar as tabelas e volumes do pipeline
GRANT USE CATALOG, USE SCHEMA, CREATE SCHEMA, CREATE TABLE, CREATE VOLUME,
      SELECT, MODIFY, READ VOLUME, WRITE VOLUME, APPLY TAG
ON CATALOG copel TO `<APPLICATION_ID>`;

-- Necessário só no primeiro deploy: a migração renomeia as tabelas antigas para *_v1_backup.
-- Pode ser revogado depois que a primeira execução em prod terminar.
GRANT MANAGE ON CATALOG copel TO `<APPLICATION_ID>`;
```

E dê permissão **Can use** no SQL warehouse (SQL Warehouses → Serverless Starter Warehouse →
Permissions), usado pelos alertas e pelo dashboard.

### 2. Segredo OAuth da service principal

Settings → Identity and access → Service principals → `copel-emergencias-cicd` → Secrets →
**Generate secret**. Copie o Client ID e o Secret direto para o GitHub (passo 3): o segredo
aparece uma única vez e **não deve ser salvo em arquivo nem no repositório**.

### 3. Secrets do GitHub

Repositório → Settings → Secrets and variables → Actions → **New repository secret**:

| Secret | Valor |
| --- | --- |
| `DATABRICKS_HOST` | URL do workspace (`https://dbc-....cloud.databricks.com`) |
| `DATABRICKS_CLIENT_ID` | Application ID da service principal |
| `DATABRICKS_CLIENT_SECRET` | Segredo gerado no passo 2 |
| `EMAIL_ALERTAS` | E-mail que recebe os alertas do job de produção |

### 4. Ambiente `production` com aprovação

Settings → Environments → **New environment** → `production` → marque **Required reviewers**
e adicione você. Assim, todo deploy em produção espera sua aprovação na aba Actions.

### 5. Proteção da branch `main`

Settings → Branches → **Add branch ruleset** (ou *branch protection rule*) para `main`:

- Require a pull request before merging
- Require status checks to pass → selecione **Lint e testes**
- Block force pushes

Com isso, nada entra na `main` sem PR e testes passando.

## Primeiro deploy em produção

1. Abra um PR de `develop_anderson` para `main` e aguarde o CI.
2. Faça o merge. O workflow **Deploy prod** roda e pede aprovação (passo 4).
3. Após o deploy, o job `copel_emergencias` fica agendado a cada 15 minutos.
   Na primeira execução, as tabelas antigas do catálogo `copel` são preservadas como
   `*_v1_backup` e as novas são reconstruídas a partir do landing (todos os snapshots).

## Quando o deploy falha

Antes de implantar, o workflow **Deploy prod** roda `.github/scripts/conferir_prod.sh`, que
confere os pré-requisitos. Cada problema aparece em **Annotations**, no resumo da execução,
já com o que fazer. Nada é implantado enquanto houver problema.

| Anotação | O que fazer |
| --- | --- |
| `Secret ausente: <nome>` | Crie o secret em **Repository secrets** (passo 3). Um secret criado só dentro do ambiente `production` não é visto pelo CI, que então pula o `bundle validate`. |
| `Autenticação no Databricks falhou` | Confira a URL em `DATABRICKS_HOST` (com `https://`) e gere um novo secret da service principal (passo 2). |
| `Warehouse inacessível` | Dê **Can use** no SQL warehouse à service principal (passo 1). |
| `Sem acesso ao catálogo copel` | Rode os `GRANT` do passo 1. |
| `databricks bundle validate falhou` / `databricks bundle deploy falhou` | A anotação traz as linhas de erro do comando. |

Depois de corrigir, rode de novo em **Actions → Deploy prod → Run workflow** (branch
`main`). Não é preciso abrir outro PR.

## Custos

O job roda em compute serverless a cada 15 minutos (96 execuções/dia, ~2 min cada).
Para reduzir o custo, aumente o intervalo em `resources/copel_emergencias.job.yml`
(`quartz_cron_expression`).
