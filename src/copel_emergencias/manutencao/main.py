"""Manutenção do volume landing: retenção dos snapshots JSON brutos.

O landing recebe ~650 KB a cada coleta (~60 MB/dia). Depois de ingerido, o conteúdo
completo de cada arquivo fica na bronze (só acréscimo), então os arquivos antigos
podem ser apagados sem perda de dado. Também remove .tmp esquecidos por gravações
interrompidas.

Segurança: só apaga pastas dia=... mais antigas que a retenção E já ingeridas na bronze.
"""

import argparse
import os
import re
import shutil
from datetime import UTC, date, datetime, timedelta

from copel_emergencias.config import Config
from copel_emergencias.esquemas import FONTES_BRONZE
from copel_emergencias.log import obter_logger

log = obter_logger("manutencao")

PADRAO_DIA = re.compile(r"ano=(\d{4})[/\\]mes=(\d{2})[/\\]dia=(\d{2})$")


def data_da_pasta(caminho: str) -> date | None:
    """'.../ano=2026/mes=12/dia=11' -> date(2026, 12, 11)."""
    encontrado = PADRAO_DIA.search(caminho)
    return date(*map(int, encontrado.groups())) if encontrado else None


def pastas_expiradas(raiz_fonte: str, limite: date, ultimo_ingerido: date) -> list[str]:
    """Pastas de dia anteriores ao limite e a um dia já ingerido na bronze."""
    expiradas = []
    for atual, subpastas, _ in os.walk(raiz_fonte):
        dia = data_da_pasta(atual)
        if dia is not None:
            subpastas.clear()  # não desce além de dia=
            if dia < limite and dia < ultimo_ingerido:
                expiradas.append(atual)
    return sorted(expiradas)


def temporarios_esquecidos(raiz: str, antes_de: datetime) -> list[str]:
    restos = []
    for atual, _, arquivos in os.walk(raiz):
        for nome in arquivos:
            caminho = os.path.join(atual, nome)
            modificado = datetime.fromtimestamp(os.path.getmtime(caminho), UTC)
            if nome.endswith(".tmp") and modificado < antes_de:
                restos.append(caminho)
    return restos


def main(argv=None):
    parser = argparse.ArgumentParser(description="Retenção do landing COPEL")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--dias-retencao", type=int, default=90)
    args = parser.parse_args(argv)
    cfg = Config(catalog=args.catalog)

    from pyspark.sql import SparkSession  # import local: o restante do módulo é testável sem Spark

    spark = SparkSession.builder.getOrCreate()
    hoje = datetime.now(UTC)
    limite = (hoje - timedelta(days=args.dias_retencao)).date()

    apagadas = 0
    for fonte, (tabela, _) in FONTES_BRONZE.items():
        ultimo = spark.sql(f"SELECT max(data_snapshot) FROM {cfg.tabela('bronze', tabela)}").first()[0]
        if ultimo is None:
            log.info(f"{fonte}: bronze vazia, nada a apagar")
            continue
        for pasta in pastas_expiradas(f"{cfg.landing}/fonte={fonte}", limite, ultimo.date()):
            shutil.rmtree(pasta)
            apagadas += 1
            log.info(f"Apagada (retenção de {args.dias_retencao} dias): {pasta}")

    for resto in temporarios_esquecidos(cfg.landing, hoje - timedelta(days=1)):
        os.remove(resto)
        log.info(f"Temporário esquecido removido: {resto}")

    log.info(f"Manutenção concluída: {apagadas} pasta(s) de dia apagada(s)")


if __name__ == "__main__":
    main()
