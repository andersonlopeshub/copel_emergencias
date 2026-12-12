"""Migração automática das tabelas criadas pelos notebooks originais (layout v1).

Nada é apagado: cada tabela antiga, sem a propriedade copel.versao_schema da versão
atual, é renomeada para <nome>_v<versão antiga>_backup (v1 = notebooks originais) e recriada no layout novo a partir do
landing (que guarda todos os snapshots brutos). Rodar de novo não faz nada.
"""

from datetime import UTC, datetime

from copel_emergencias.config import Config
from copel_emergencias.esquemas import VERSAO_SCHEMA
from copel_emergencias.log import obter_logger

log = obter_logger("migracoes")

PROPRIEDADE_VERSAO = "copel.versao_schema"

# Tabelas cujo layout mudou na versão 2 (bronze.eventos saiu da bronze: virou gold)
TABELAS_VERSIONADAS = [
    ("bronze", "interrupcoes_raw"),
    ("bronze", "contingencia_raw"),
    ("bronze", "populacao_raw"),
    ("bronze", "eventos"),
    ("silver", "interrupcoes"),
    ("silver", "equipes"),
    ("silver", "contingencia"),
    ("silver", "populacao"),
    # Gold: passou de CREATE OR REPLACE para definição fixa + INSERT OVERWRITE
    ("gold", "eventos"),
    ("gold", "resumo_distrital"),
    ("gold", "resumo_municipio"),
    ("gold", "historico_eventos"),
    ("gold", "indicadores_diarios"),
]


def versao_da_tabela(spark, tabela: str) -> str | None:
    propriedades = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {tabela}").collect()}
    return propriedades.get(PROPRIEDADE_VERSAO)


def migrar(spark, cfg: Config) -> list[str]:
    """Renomeia para backup as tabelas fora da versão atual. Devolve os backups criados."""
    backups = []
    for schema, nome in TABELAS_VERSIONADAS:
        tabela = cfg.tabela(schema, nome)
        if not spark.catalog.tableExists(tabela):
            continue
        versao = versao_da_tabela(spark, tabela)
        if versao == VERSAO_SCHEMA:
            continue
        # Tabela sem a propriedade = layout v1 (criada pelos notebooks originais)
        backup = cfg.tabela(schema, f"{nome}_v{versao or 1}_backup")
        if spark.catalog.tableExists(backup):
            backup = f"{backup}_{datetime.now(UTC):%Y%m%d%H%M%S}"
        spark.sql(f"ALTER TABLE {tabela} RENAME TO {backup}")
        log.warning(f"Tabela no layout antigo preservada: {tabela} -> {backup}")
        backups.append(backup)
    if not backups:
        log.info(f"Tabelas já na versão {VERSAO_SCHEMA}: nada a migrar")
    return backups
