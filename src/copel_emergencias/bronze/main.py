"""Camada Bronze COPEL: API -> landing -> tabelas *_raw (dado bruto, só acréscimo).

Fluxo:
  1. Extração: API Copel -> volume landing (1 JSON por fonte e coleta). Ver api.py.
  2. Ingestão: Auto Loader lê só os arquivos NOVOS do landing e acrescenta 1 linha
     por snapshot em <catalog>.bronze.*_raw, com o schema do contrato (esquemas.py).

A bronze guarda o dado como chegou (append-only). Limpeza, deduplicação e
agregações ficam na silver e na gold.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from copel_emergencias.api import extrair_para_landing
from copel_emergencias.config import Config, ler_config
from copel_emergencias.esquemas import (
    FONTES_BRONZE,
    VERSAO_SCHEMA,
    colunas_bronze,
    ddl_bronze,
    schema_leitura,
)
from copel_emergencias.governanca import aplicar_tags, descrever_schemas
from copel_emergencias.log import obter_logger
from copel_emergencias.migracoes import PROPRIEDADE_VERSAO, migrar
from copel_emergencias.transformacoes import data_snapshot_do_arquivo

log = obter_logger("bronze")


def preparar_catalogo(spark, cfg: Config) -> None:
    """Garante schemas e volumes do pipeline (o catálogo já precisa existir)."""
    for schema in ("bronze", "silver", "gold", "monitoramento"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{schema}")
    for volume in ("landing", "checkpoints"):
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {cfg.catalog}.bronze.{volume}")
    descrever_schemas(spark, cfg.catalog)


def criar_tabelas(spark, cfg: Config) -> None:
    """Tabelas bronze com o DDL do contrato, só acréscimo (delta.appendOnly)."""
    for fonte, (tabela, schema_json) in FONTES_BRONZE.items():
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {cfg.tabela("bronze", tabela)} (
              {ddl_bronze(schema_json)}
            )
            COMMENT 'Bronze: 1 linha por snapshot bruto da fonte {fonte} da API Copel'
            TBLPROPERTIES (
              '{PROPRIEDADE_VERSAO}' = '{VERSAO_SCHEMA}',
              'delta.appendOnly' = 'true'
            )
        """)
        aplicar_tags(spark, cfg.tabela("bronze", tabela), "bronze")


def ingerir(spark, cfg: Config) -> None:
    """Auto Loader: landing -> bronze, processando apenas arquivos ainda não lidos."""
    consultas = []
    for fonte, (tabela, schema_json) in FONTES_BRONZE.items():
        leitura = (spark.readStream
                   .format("cloudFiles")
                   .option("cloudFiles.format", "json")
                   .option("multiLine", "true")              # 1 arquivo = 1 objeto JSON
                   .option("pathGlobFilter", "*.json")       # ignora .tmp de gravações em andamento
                   .option("rescuedDataColumn", "_rescued_data")
                   .schema(schema_leitura(schema_json))      # contrato explícito
                   .load(f"{cfg.landing}/fonte={fonte}"))
        linhas = (leitura
                  .withColumn("data_snapshot", data_snapshot_do_arquivo(F.col("_metadata.file_path")))
                  .withColumn("_source_file", F.col("_metadata.file_path"))
                  .withColumn("_ingested_at", F.current_timestamp())
                  .select(*colunas_bronze(schema_json)))
        consultas.append((tabela, linhas.writeStream
                          .option("checkpointLocation", cfg.checkpoint("bronze", tabela, VERSAO_SCHEMA))
                          .trigger(availableNow=True)   # lê o que há de novo e encerra
                          .queryName(f"bronze_{tabela}")
                          .toTable(cfg.tabela("bronze", tabela))))

    for tabela, consulta in consultas:
        consulta.awaitTermination()
        log.info(f"bronze.{tabela}: ingestão incremental concluída")


def verificar(spark, cfg: Config) -> None:
    """Resumo: snapshots acumulados por tabela bronze."""
    partes = [f"SELECT '{t}' AS tabela, count(*) AS snapshots, max(data_snapshot) AS ultimo_snapshot "
              f"FROM {cfg.tabela('bronze', t)}" for t, _ in FONTES_BRONZE.values()]
    spark.sql(" UNION ALL ".join(partes)).show(truncate=False)


def main(argv=None):
    cfg = ler_config("Camada bronze COPEL", argv)
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    preparar_catalogo(spark, cfg)
    migrar(spark, cfg)
    criar_tabelas(spark, cfg)
    extrair_para_landing(cfg.landing)
    ingerir(spark, cfg)
    verificar(spark, cfg)


if __name__ == "__main__":
    main()
