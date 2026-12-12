#!/usr/bin/env bash
# Roda um comando e, se ele falhar, mostra as linhas de erro nas anotações da
# execução (o resumo da página do workflow), sem precisar abrir o log da etapa.
#
# Uso: bash .github/scripts/rodar.sh "<título>" <comando> [argumentos...]
set -uo pipefail

titulo="$1"
shift
log="$(mktemp)"

"$@" 2>&1 | tee "$log"
status=${PIPESTATUS[0]}

if [ "$status" -ne 0 ]; then
  erro="$(grep -iE 'error|erro' "$log" | tail -n 10)"
  [ -z "$erro" ] && erro="$(tail -n 10 "$log")"
  # Comandos do GitHub Actions: %, CR e LF precisam ser codificados
  erro="${erro//'%'/'%25'}"
  erro="${erro//$'\r'/'%0D'}"
  erro="${erro//$'\n'/'%0A'}"
  echo "::error title=${titulo} falhou::${erro}"
fi
exit "$status"
