"""Transformações das camadas, escritas como funções puras (DataFrame -> DataFrame).

Ficam separadas da leitura/gravação para poderem ser testadas localmente com
pyspark, sem Databricks. Todos os horários são tratados em UTC.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

FMT_API = "yyyy-MM-dd HH:mm:ss"  # formato de data/hora dos campos da API Copel

# Fuso dos campos data_inicio e previsao_restabelecimento da API: UTC-6.
# A API não informa o fuso. Verificado em 11/12/2026 com 7 snapshots (04h a 07h UTC):
#  - a faixa_duracao publicada pela própria Copel só bate com a duração calculada
#    assumindo UTC-6 (ex.: faixa 6h_12h = 6,0h a 12,0h; em UTC daria 12h a 18h);
#  - a interrupção mais recente começa sempre ~6h "antes" da coleta em UTC, mesmo com
#    o arquivo gerado segundos antes (cabeçalho Last-Modified).
# Não é o horário de Brasília (UTC-3). A regra de qualidade "faixa_duracao_coerente"
# (qualidade.py) confere isso a cada execução e alerta se a Copel mudar o fuso.
# O campo atualizacao da contingência já vem com fuso explícito (+00:00).
FUSO_API = "-06:00"


def data_snapshot_do_arquivo(arquivo: Column) -> Column:
    """Momento da coleta (UTC) a partir do nome do arquivo: snapshot=YYYY-MM-DDTHH-MM-SS.json"""
    carimbo = F.regexp_extract(arquivo, r"snapshot=([0-9T-]+)\.json", 1)
    return F.to_timestamp(
        F.regexp_replace(carimbo, r"^(\d{4}-\d{2}-\d{2})T(\d{2})-(\d{2})-(\d{2})$", "$1 $2:$3:$4"),
        FMT_API)


def horario_api_em_utc(coluna: Column) -> Column:
    """Converte data/hora da API (texto em UTC-6, sem fuso) para timestamp UTC."""
    return F.to_utc_timestamp(F.to_timestamp(coluna, FMT_API), FUSO_API)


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
            horario_api_em_utc(o.data_inicio).alias("data_inicio"),
            horario_api_em_utc(o.previsao_restabelecimento).alias("previsao_restabelecimento"),
            o.status_equipe.alias("status_equipe"),
            o.tem_nds.alias("tem_nds"),
            o.qtd_consumidores.alias("qtd_consumidores"),
            o.equipe_id.alias("equipe_id"),
            "data_snapshot",
            "_source_file",
        ))


def regras_quarentena() -> dict[str, Column]:
    """Linha inválida não entra na silver: vai para a quarentena com o motivo."""
    return {
        "id_ocorrencia_nulo": F.col("id_ocorrencia").isNull(),
        "data_inicio_invalida": F.col("data_inicio").isNull(),
        "consumidores_negativos": F.coalesce(F.col("qtd_consumidores"), F.lit(0)) < 0,
    }


def separar_quarentena(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Divide em (válidas, quarentena). A quarentena ganha a coluna motivo."""
    motivos = F.concat_ws(",", *[F.when(cond, F.lit(nome)) for nome, cond in regras_quarentena().items()])
    marcado = df.withColumn("motivo", motivos)
    validas = marcado.filter(F.col("motivo") == "").drop("motivo")
    quarentena = marcado.filter(F.col("motivo") != "")
    return validas, quarentena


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
