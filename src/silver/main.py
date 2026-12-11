"""Camada Silver COPEL: Auto Loader + MERGE.

Convertido do notebook "Silver COPEL.ipynb".

Lê os snapshots JSON do landing (a mesma fonte do bronze) com Auto Loader e grava
tabelas silver limpas e tipadas com MERGE idempotente:

| Tabela silver                 | Conteúdo                                   | Chave do MERGE  |
| ----------------------------- | ------------------------------------------ | --------------- |
| <catalog>.silver.interrupcoes | 1 linha por localidade atingida            | chave_detalhe   |
| <catalog>.silver.equipes      | 1 linha por equipe de emergência alocada   | cod_equipe      |
| <catalog>.silver.contingencia | 1 linha por snapshot (histórico preservado)| data_snapshot   |
| <catalog>.silver.populacao    | 1 linha por município                      | municipio       |

O Auto Loader processa apenas arquivos novos (checkpoint): reexecutar não duplica.
"""

import argparse

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StructType

FMT = "yyyy-MM-dd HH:mm:ss"  # formato de data/hora na API Copel


def criar_tabelas(spark, catalog):
    """Cria as tabelas silver (alvo do MERGE). IF NOT EXISTS: não recria as existentes."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.silver.interrupcoes (
          chave_detalhe              STRING    COMMENT 'Chave do MERGE: md5 do detalhe da ocorrência (id_ocorrencia se repete por bairro)',
          id_ocorrencia              STRING    COMMENT 'Identificador da ocorrência (não é único: 1 ocorrência gera várias linhas, uma por bairro)',
          numero_sequencial          STRING,
          distrital                  STRING    COMMENT 'Distrital Copel (ex.: DNRT = Londrina)',
          bsc                        STRING,
          municipio                  STRING,
          bairro                     STRING,
          latitude                   DOUBLE,
          longitude                  DOUBLE,
          tipo_principal             STRING,
          tipo_interrupcao           STRING,
          tipo_evento                STRING,
          eh_programada              BOOLEAN,
          faixa_duracao              STRING,
          data_inicio                TIMESTAMP COMMENT 'Início da interrupção (parseado de yyyy-MM-dd HH:mm:ss)',
          previsao_restabelecimento  TIMESTAMP,
          status_equipe              STRING,
          tem_nds                    BOOLEAN,
          qtd_consumidores           BIGINT,
          equipe_id                  STRING,
          data_snapshot              TIMESTAMP COMMENT 'Momento da coleta na API (do nome do arquivo do landing)',
          _ingested_at               TIMESTAMP COMMENT 'Quando a silver processou a linha',
          _source_file               STRING    COMMENT 'Arquivo JSON de origem no landing'
        )
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.silver.equipes (
          cod_equipe                 STRING    COMMENT 'Código da equipe (chave do MERGE)',
          distrital                  STRING,
          bsc                        STRING,
          municipio                  STRING,
          municipios                 ARRAY<STRING> COMMENT 'Municípios atendidos',
          compartilhada              BOOLEAN,
          data_snapshot              TIMESTAMP,
          _ingested_at               TIMESTAMP,
          _source_file               STRING
        )
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.silver.contingencia (
          data_snapshot              TIMESTAMP COMMENT 'Snapshot da coleta (chave do MERGE: preserva o histórico)',
          atualizacao                STRING    COMMENT 'Horário de atualização informado pela Copel',
          base                       STRING,
          nivel                      STRING    COMMENT 'Estágio de contingência (branco → marrom)',
          percentual                 BIGINT,
          chaves                     BIGINT,
          chi_acumulado              BIGINT,
          consumidores               BIGINT,
          emergencias                BIGINT,
          equipes                    BIGINT,
          equipes_disponiveis        BIGINT,
          distrital                  STRING,
          ano                        INT,
          mes                        INT,
          dia                        INT,
          _ingested_at               TIMESTAMP,
          _source_file               STRING
        )
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.silver.populacao (
          municipio                  STRING    COMMENT 'Município (chave do MERGE)',
          lat                        DOUBLE,
          lon                        DOUBLE,
          populacao                  BIGINT,
          data_snapshot              TIMESTAMP,
          _ingested_at               TIMESTAMP,
          _source_file               STRING
        )
    """)
    print("Tabelas silver prontas.")


def schema_bronze(spark, tabela, campos):
    """Schema explícito para o Auto Loader, derivado da tabela bronze.

    A inferência de amostra do Auto Loader tipa os arrays (ocorrencias, equipes,
    matriz) como STRING; com o schema do bronze os arrays vêm com o tipo correto.
    """
    bruto = spark.table(tabela).schema
    schema = StructType([c for c in bruto.fields if c.name in campos])
    # O Auto Loader descobre as colunas de partição (ano=, mes=, dia=) do landing;
    # com schema explícito elas precisam estar declaradas
    for particao in ("ano", "mes", "dia"):
        schema = schema.add(particao, IntegerType())
    return schema


def _procedencia(lote):
    """Deriva data_snapshot do nome do arquivo (snapshot=YYYY-MM-DDTHH-MM-SS.json)
    e carimba a auditoria da silver."""
    return (lote
        .withColumn("data_snapshot", F.to_timestamp(F.regexp_replace(
            F.regexp_extract(F.col("_source_file"), r"snapshot=([^/]+)\.json", 1),
            r"^(\d{4}-\d{2}-\d{2})T(\d{2})-(\d{2})-(\d{2})$", "$1 $2:$3:$4")))
        .withColumn("_ingested_at", F.current_timestamp()))


def _ultima_versao(lote, chaves):
    """Deduplica o lote: de cada chave, mantém apenas a versão do snapshot mais recente."""
    janela = Window.partitionBy(*chaves).orderBy(F.col("data_snapshot").desc())
    return (lote
        .withColumn("_rank", F.row_number().over(janela))
        .filter(F.col("_rank") == 1)
        .drop("_rank"))


def _merge(spark, tabela, lote, condicao, apagar_faltantes=False):
    """MERGE idempotente; opcionalmente remove o que não está no snapshot atual."""
    merge = (DeltaTable.forName(spark, tabela).alias("t")
        .merge(lote.alias("s"), condicao)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll())
    if apagar_faltantes:
        merge = merge.whenNotMatchedBySourceDelete()
    merge.execute()


def criar_upserts(catalog):
    """Funções foreachBatch de cada tabela silver."""

    def upsert_interrupcoes(lote, batch_id):
        """Explode o array ocorrencias de cada snapshot e limpa os tipos."""
        limpo = (_procedencia(lote)
            .select(F.explode("ocorrencias").alias("o"), "_source_file", "data_snapshot", "_ingested_at")
            .select(
                "_source_file", "data_snapshot", "_ingested_at",
                # id_ocorrencia se repete (1 ocorrência → N bairros); a chave estável
                # do detalhe mantém 1 linha e atualiza campos voláteis sem gerar duplicatas
                F.md5(F.concat_ws("||",
                    F.col("o.id_ocorrencia"), F.col("o.numero_sequencial"), F.col("o.distrital"),
                    F.col("o.bsc"), F.col("o.municipio"), F.col("o.bairro"),
                    F.col("o.data_inicio"))).alias("chave_detalhe"),
                F.col("o.id_ocorrencia").alias("id_ocorrencia"),
                F.col("o.numero_sequencial").alias("numero_sequencial"),
                F.col("o.distrital").alias("distrital"),
                F.col("o.bsc").alias("bsc"),
                F.col("o.municipio").alias("municipio"),
                F.col("o.bairro").alias("bairro"),
                F.col("o.latitude").alias("latitude"),
                F.col("o.longitude").alias("longitude"),
                F.col("o.tipo_principal").alias("tipo_principal"),
                F.col("o.tipo_interrupcao").alias("tipo_interrupcao"),
                F.col("o.tipo_evento").alias("tipo_evento"),
                F.col("o.eh_programada").alias("eh_programada"),
                F.col("o.faixa_duracao").alias("faixa_duracao"),
                F.to_timestamp(F.col("o.data_inicio"), FMT).alias("data_inicio"),
                F.to_timestamp(F.col("o.previsao_restabelecimento"), FMT).alias("previsao_restabelecimento"),
                F.col("o.status_equipe").alias("status_equipe"),
                F.col("o.tem_nds").alias("tem_nds"),
                F.col("o.qtd_consumidores").alias("qtd_consumidores"),
                F.col("o.equipe_id").alias("equipe_id")))
        _merge(lote.sparkSession, f"{catalog}.silver.interrupcoes",
               _ultima_versao(limpo, ["chave_detalhe"]),
               "t.chave_detalhe = s.chave_detalhe", apagar_faltantes=True)

    def upsert_equipes(lote, batch_id):
        """Explode o array equipes de cada snapshot."""
        limpo = (_procedencia(lote)
            .select(F.explode("equipes").alias("e"), "_source_file", "data_snapshot", "_ingested_at")
            .select(
                "_source_file", "data_snapshot", "_ingested_at",
                F.col("e.cod_equipe").alias("cod_equipe"),
                F.col("e.distrital").alias("distrital"),
                F.col("e.bsc").alias("bsc"),
                F.col("e.municipio").alias("municipio"),
                F.col("e.municipios").alias("municipios"),
                F.col("e.compartilhada").alias("compartilhada")))
        _merge(lote.sparkSession, f"{catalog}.silver.equipes",
               _ultima_versao(limpo, ["cod_equipe"]),
               "t.cod_equipe = s.cod_equipe", apagar_faltantes=True)

    def upsert_contingencia(lote, batch_id):
        """1 linha por snapshot: histórico completo do estágio de contingência."""
        limpo = _procedencia(lote).select(
            "_source_file", "data_snapshot", "_ingested_at",
            "atualizacao", "base", "nivel", "percentual", "chaves", "chi_acumulado",
            "consumidores", "emergencias", "equipes", "equipes_disponiveis",
            "distrital", "ano", "mes", "dia")
        _merge(lote.sparkSession, f"{catalog}.silver.contingencia",
               _ultima_versao(limpo, ["data_snapshot"]),
               "t.data_snapshot = s.data_snapshot")

    def upsert_populacao(lote, batch_id):
        """Explode a matriz município → população."""
        limpo = (_procedencia(lote)
            .select(F.explode("matriz").alias("m"), "_source_file", "data_snapshot", "_ingested_at")
            .select(
                "_source_file", "data_snapshot", "_ingested_at",
                F.col("m.municipio").alias("municipio"),
                F.col("m.lat").alias("lat"),
                F.col("m.lon").alias("lon"),
                F.col("m.populacao").alias("populacao")))
        _merge(lote.sparkSession, f"{catalog}.silver.populacao",
               _ultima_versao(limpo, ["municipio"]),
               "t.municipio = s.municipio")

    return upsert_interrupcoes, upsert_equipes, upsert_contingencia, upsert_populacao


def processar(spark, catalog):
    """Auto Loader sobre os snapshots JSON do landing, 1 stream por tabela silver."""
    landing = f"/Volumes/{catalog}/bronze/landing/interrupcoes"
    ckpt = f"/Volumes/{catalog}/bronze/checkpoints/silver"

    schema_mapa = schema_bronze(spark, f"{catalog}.bronze.interrupcoes_raw",
        ["equipes", "media_equipes_24h", "ocorrencias", "pico_equipes_24h"])
    schema_contingencia = schema_bronze(spark, f"{catalog}.bronze.contingencia_raw",
        ["atualizacao", "base", "chaves", "chi_acumulado", "consumidores", "distrital",
         "emergencias", "equipes", "equipes_disponiveis", "nivel", "percentual"])
    schema_populacao = schema_bronze(spark, f"{catalog}.bronze.populacao_raw", ["matriz"])

    upsert_interrupcoes, upsert_equipes, upsert_contingencia, upsert_populacao = criar_upserts(catalog)

    fontes = {
        "interrupcoes": ("fonte=mapa_poligonos_data", schema_mapa, upsert_interrupcoes),
        "equipes":      ("fonte=mapa_poligonos_data", schema_mapa, upsert_equipes),
        "contingencia": ("fonte=contingencia_copel",  schema_contingencia, upsert_contingencia),
        "populacao":    ("fonte=validador_populacao", schema_populacao, upsert_populacao),
    }

    def iniciar(nome, fonte, schema, upsert):
        leitura = (spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .schema(schema)  # schema explícito (do bronze): a inferência de amostra tipa arrays como STRING
            .option("cloudFiles.schemaLocation", f"{ckpt}/_schemas/{nome}")
            .option("cloudFiles.schemaEvolutionMode", "rescue")  # campos novos vão para _rescued_data
            .load(f"{landing}/{fonte}")
            .select("*", F.col("_metadata.file_path").alias("_source_file")))  # metadata precisa estar na leitura, antes do foreachBatch
        return (leitura.writeStream
            .foreachBatch(upsert)
            .option("checkpointLocation", f"{ckpt}/{nome}")
            .trigger(availableNow=True)  # processa os arquivos novos e encerra (lote incremental)
            .queryName(f"silver_{nome}")
            .start())

    consultas = {nome: iniciar(nome, fonte, schema, upsert)
                 for nome, (fonte, schema, upsert) in fontes.items()}

    for nome, consulta in consultas.items():
        consulta.awaitTermination()
        linhas = (consulta.lastProgress or {}).get("numInputRows")
        print(f"silver_{nome}: encerrado | snapshots lidos -> {linhas}")


def verificar(spark, catalog):
    """Verificação: linhas e chaves distintas por tabela silver."""
    spark.sql(f"""
        SELECT 'interrupcoes' AS tabela, count(*) AS linhas, count(DISTINCT chave_detalhe) AS chaves_distintas, max(data_snapshot) AS ultimo_snapshot
        FROM {catalog}.silver.interrupcoes
        UNION ALL
        SELECT 'equipes', count(*), count(DISTINCT cod_equipe), max(data_snapshot) FROM {catalog}.silver.equipes
        UNION ALL
        SELECT 'contingencia', count(*), count(DISTINCT data_snapshot), max(data_snapshot) FROM {catalog}.silver.contingencia
        UNION ALL
        SELECT 'populacao', count(*), count(DISTINCT municipio), max(data_snapshot) FROM {catalog}.silver.populacao
    """).show(truncate=False)


def main():
    parser = argparse.ArgumentParser(description="Camada silver COPEL")
    parser.add_argument("--catalog", default="copel", help="Catálogo do Unity Catalog")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    criar_tabelas(spark, args.catalog)
    processar(spark, args.catalog)
    verificar(spark, args.catalog)


if __name__ == "__main__":
    main()
