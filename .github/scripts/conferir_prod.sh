#!/usr/bin/env bash
# Confere os pré-requisitos do deploy em produção antes de rodar o bundle.
# Cada problema vira uma anotação de erro com o que fazer (ver docs/cicd.md).
# Assim o deploy não publica um job que falharia a cada 15 minutos.
set -uo pipefail

CATALOGO="copel"
WAREHOUSE="Serverless Starter Warehouse"   # o mesmo do lookup em databricks.yml
problemas=0

erro() {
  echo "::error title=$1::$2"
  problemas=$((problemas + 1))
}

# 1. Secrets do GitHub
for par in DATABRICKS_HOST:DATABRICKS_HOST DATABRICKS_CLIENT_ID:DATABRICKS_CLIENT_ID \
           DATABRICKS_CLIENT_SECRET:DATABRICKS_CLIENT_SECRET BUNDLE_VAR_email_alertas:EMAIL_ALERTAS; do
  variavel="${par%%:*}"
  secret="${par##*:}"
  if [ -z "${!variavel:-}" ]; then
    erro "Secret ausente: ${secret}" \
      "Crie o secret ${secret} em Settings > Secrets and variables > Actions > Repository secrets (docs/cicd.md, passo 3)."
  fi
done
if [ "$problemas" -gt 0 ]; then
  exit 1
fi

# 2. Autenticação como a service principal
if ! identidade="$(databricks current-user me --output json 2>&1)"; then
  erro "Autenticação no Databricks falhou" \
    "Confira DATABRICKS_HOST (URL com https://), DATABRICKS_CLIENT_ID e DATABRICKS_CLIENT_SECRET. Detalhe: $(echo "$identidade" | tail -n 1)"
  exit 1
fi
echo "Autenticado como: $(echo "$identidade" | jq -r '.displayName // .userName')"

# 3. SQL warehouse visível para a service principal (alertas e dashboard)
if ! databricks warehouses list --output json \
    | jq -e --arg nome "$WAREHOUSE" '[.. | objects | select(.name? == $nome)] | length > 0' > /dev/null; then
  erro "Warehouse inacessível: ${WAREHOUSE}" \
    "Dê a permissão Can use à service principal em SQL Warehouses > ${WAREHOUSE} > Permissions (docs/cicd.md, passo 1)."
fi

# 4. Acesso ao catálogo de produção (o job grava nele a cada execução)
if ! saida="$(databricks catalogs get "$CATALOGO" --output json 2>&1)"; then
  erro "Sem acesso ao catálogo ${CATALOGO}" \
    "Rode os GRANTs de docs/cicd.md (passo 1) para a service principal. Detalhe: $(echo "$saida" | tail -n 1)"
fi

if [ "$problemas" -gt 0 ]; then
  echo "Pré-requisitos com problema: ${problemas}. Nada foi implantado."
  exit 1
fi
echo "Pré-requisitos do deploy em produção: OK"
