"""Transformações das camadas, escritas como funções puras (DataFrame -> DataFrame).

Ficam separadas da leitura/gravação para poderem ser testadas localmente com
pyspark, sem Databricks. Todos os horários são tratados em UTC.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

FMT_API = "yyyy-MM-dd HH:mm:ss"  # formato de data/hora dos campos da API Copel


def data_snapshot_do_arquivo(arquivo: Column) -> Column:
    """Momento da coleta (UTC) a partir do nome do arquivo: snapshot=YYYY-MM-DDTHH-MM-SS.json"""
    carimbo = F.regexp_extract(arquivo, r"snapshot=([0-9T-]+)\.json", 1)
    return F.to_timestamp(
        F.regexp_replace(carimbo, r"^(\d{4}-\d{2}-\d{2})T(\d{2})-(\d{2})-(\d{2})$", "$1 $2:$3:$4"),
        FMT_API)


def apenas_ultimo_snapshot(lote: DataFrame) -> DataFrame:
    """Mantém só as linhas do snapshot mais recente do lote.

    Tabelas de estado atual precisam refletir a última foto da API. Se o lote trouxer
    vários snapshots (primeira carga ou recuperação após falha), juntar todos deixaria
    interrupções já encerradas na tabela.
    """
    janela = Window.partitionBy(F.lit(1))
    return (lote.withColumn("_max_snapshot", F.max("data_snapshot").over(janela))
            .filter(F.col("data_snapshot") == F.col("_max_snapshot"))
            .drop("_max_snapshot"))


def ultima_versao(df: DataFrame, chaves: list[str]) -> DataFrame:
    """Deduplica por chave, mantendo a versão do snapshot mais recente."""
    janela = Window.partitionBy(*chaves).orderBy(F.col("data_snapshot").desc())
    return (df.withColumn("_rank", F.row_number().over(janela))
            .filter(F.col("_rank") == 1)
            .drop("_rank"))


def _auditoria_silver(df: DataFrame) -> DataFrame:
    return df.withColumn("_ingested_at", F.current_timestamp())


def ocorrencias_limpas(bronze: DataFrame) -> DataFrame:
    """1 linha por localidade atingida (a API repete id_ocorrencia em cada bairro)."""
    o = F.col("o")
    return _auditoria_silver(
        bronze.select(F.explode("ocorrencias").alias("o"), "data_snapshot", "_source_file")
        .select(
            # Chave estável do detalhe: id_ocorrencia sozinho não é único
            F.md5(F.concat_ws("||", o.id_ocorrencia, o.numero_sequencial, o.distrital, o.bsc,
                              o.municipio, o.bairro, o.data_inicio)).alias("chave_detalhe"),
            o.id_ocorrencia.alias("id_ocorrencia"),
            o.numero_sequencial.alias("numero_sequencial"),
            o.distrital.alias("distrital"),
            o.bsc.alias("bsc"),
            o.municipio.alias("municipio"),
            o.bairro.alias("bairro"),
            o.latitude.alias("latitude"),
            o.longitude.alias("longitude"),
            o.tipo_principal.alias("tipo_principal"),
            o.tipo_interrupcao.alias("tipo_interrupcao"),
            o.tipo_evento.alias("tipo_evento"),
            o.eh_programada.alias("eh_programada"),
            o.faixa_duracao.alias("faixa_duracao"),
            F.to_timestamp(o.data_inicio, FMT_API).alias("data_inicio"),
            F.to_timestamp(o.previsao_restabelecimento, FMT_API).alias("previsao_restabelecimento"),
            o.status_equipe.alias("status_equipe"),
            o.tem_nds.alias("tem_nds"),
            o.qtd_consumidores.alias("qtd_consumidores"),
            o.equipe_id.alias("equipe_id"),
            "data_snapshot",
            "_source_file",
        ))


def equipes_limpas(bronze: DataFrame) -> DataFrame:
    """1 linha por equipe de emergência alocada."""
    e = F.col("e")
    return _auditoria_silver(
        bronze.select(F.explode("equipes").alias("e"), "data_snapshot", "_source_file")
        .select(
            e.cod_equipe.alias("cod_equipe"),
            e.distrital.alias("distrital"),
            e.bsc.alias("bsc"),
            e.municipio.alias("municipio"),
            e.municipios.alias("municipios"),
            e.compartilhada.alias("compartilhada"),
            "data_snapshot",
            "_source_file",
        ))


def contingencia_limpa(bronze: DataFrame) -> DataFrame:
    """1 linha por snapshot do estágio de contingência (histórico preservado)."""
    return _auditoria_silver(bronze.select(
        "data_snapshot",
        "atualizacao",
        # "2026-12-11 06:24:00+00:00": a própria API informa o fuso (UTC)
        F.to_timestamp("atualizacao").alias("atualizacao_utc"),
        "base", "nivel", "percentual", "chaves", "chi_acumulado", "consumidores",
        "emergencias", "equipes", "equipes_disponiveis", "distrital",
        "_source_file",
    ))


def populacao_limpa(bronze: DataFrame) -> DataFrame:
    """1 linha por município com população e coordenadas."""
    m = F.col("m")
    return _auditoria_silver(
        bronze.select(F.explode("matriz").alias("m"), "data_snapshot", "_source_file")
        .select(
            m.municipio.alias("municipio"),
            m.lat.alias("lat"),
            m.lon.alias("lon"),
            m.populacao.alias("populacao"),
            "data_snapshot",
            "_source_file",
        ))
