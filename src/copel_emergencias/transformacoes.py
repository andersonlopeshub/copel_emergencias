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


# Localidade atingida = ocorrência + distrital + base + município + bairro.
# data_inicio NÃO entra na chave: a Copel altera esse campo entre coletas (verificado em
# 11/12/2026: 367 de 848 localidades mudaram de início, mediana de 151 min, até 22h).
CHAVE_LOCALIDADE = ["id_ocorrencia", "numero_sequencial", "distrital", "bsc", "municipio", "bairro"]


def ocorrencias_limpas(bronze: DataFrame) -> DataFrame:
    """1 linha por localidade atingida em cada coleta.

    A API publica 1 linha por PONTO atingido: um mesmo bairro pode ter vários pontos,
    com coordenadas e consumidores próprios. Aqui eles são somados por localidade
    (qtd_pontos indica quantos eram). Antes disso, linhas repetidas pela própria API
    (iguais exceto por 1s em data_inicio, falha vista em 11/12/2026 07:49 UTC) são
    descartadas para não contar consumidores em dobro.
    """
    o = F.col("o")
    pontos = (bronze.select(F.explode("ocorrencias").alias("o"), "data_snapshot", "_source_file")
              .select(
                  *[o[c].alias(c) for c in CHAVE_LOCALIDADE],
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
                  "_source_file")
              # Mesmo ponto repetido pela API: tudo igual exceto data_inicio
              .dropDuplicates(["data_snapshot", *CHAVE_LOCALIDADE, "latitude", "longitude",
                               "qtd_consumidores", "status_equipe", "equipe_id"]))

    localidades = (pontos.groupBy("data_snapshot", *CHAVE_LOCALIDADE).agg(
        F.round(F.avg("latitude"), 6).alias("latitude"),       # centróide dos pontos
        F.round(F.avg("longitude"), 6).alias("longitude"),
        F.max("tipo_principal").alias("tipo_principal"),
        F.max("tipo_interrupcao").alias("tipo_interrupcao"),
        F.max("tipo_evento").alias("tipo_evento"),
        F.max("eh_programada").alias("eh_programada"),
        F.min_by("faixa_duracao", "data_inicio").alias("faixa_duracao"),
        F.min("data_inicio").alias("data_inicio"),
        F.max("previsao_restabelecimento").alias("previsao_restabelecimento"),
        F.max("status_equipe").alias("status_equipe"),
        F.max("tem_nds").alias("tem_nds"),
        F.sum("qtd_consumidores").alias("qtd_consumidores"),
        F.count(F.lit(1)).alias("qtd_pontos"),
        F.max("equipe_id").alias("equipe_id"),
        F.max("_source_file").alias("_source_file")))

    return _auditoria_silver(localidades.select(
        F.md5(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("")) for c in CHAVE_LOCALIDADE]))
        .alias("chave_detalhe"),
        *CHAVE_LOCALIDADE,
        "latitude", "longitude", "tipo_principal", "tipo_interrupcao", "tipo_evento", "eh_programada",
        "faixa_duracao", "data_inicio", "previsao_restabelecimento", "status_equipe", "tem_nds",
        "qtd_consumidores", "qtd_pontos", "equipe_id", "data_snapshot", "_source_file"))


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


# --- Histórico das interrupções --------------------------------------------------
# A API só publica o que está EM ANDAMENTO: quando uma localidade some entre duas
# coletas, a interrupção terminou nesse intervalo. Com isso o pipeline estima o fim
# real (que a Copel não publica) com precisão igual ao intervalo entre coletas.

ATRIBUTOS_HISTORICO = [
    "id_ocorrencia", "numero_sequencial", "distrital", "bsc", "municipio", "bairro", "latitude",
    "longitude", "tipo_principal", "tipo_interrupcao", "tipo_evento", "eh_programada", "faixa_duracao",
    "data_inicio", "previsao_restabelecimento", "status_equipe", "tem_nds", "qtd_consumidores",
    "qtd_pontos", "equipe_id", "_source_file",
]
ENCERRAMENTO = ["encerrada", "data_fim_estimada", "duracao_h", "duracao_observada_h", "precisao_fim_min"]


def snapshots_do_lote(bronze: DataFrame) -> DataFrame:
    """1 linha por coleta da API, com quantas localidades estavam em andamento."""
    return (bronze.groupBy("data_snapshot")
            .agg(F.max(F.size("ocorrencias")).alias("qtd_localidades"))
            .withColumn("_ingested_at", F.current_timestamp()))


def consolidar_por_chave(detalhe: DataFrame) -> DataFrame:
    """1 linha por localidade (chave_detalhe): atributos da última vez em que foi vista,
    primeira/última coleta em que apareceu, maior número de consumidores afetados e o
    MENOR início já informado pela Copel (o campo muda entre coletas)."""
    vistas = (detalhe.groupBy("chave_detalhe")
              .agg(F.min("data_snapshot").alias("primeiro_visto"),
                   F.max("data_snapshot").alias("ultimo_visto"),
                   F.max("qtd_consumidores").alias("max_consumidores"),
                   F.min("data_inicio").alias("_inicio_mais_antigo")))
    ultima = ultima_versao(detalhe, ["chave_detalhe"]).select("chave_detalhe", *ATRIBUTOS_HISTORICO)
    return (ultima.join(vistas, "chave_detalhe")
            .withColumn("data_inicio", F.col("_inicio_mais_antigo"))
            .drop("_inicio_mais_antigo")
            .withColumn("encerrada", F.lit(False))
            .withColumn("data_fim_estimada", F.lit(None).cast("timestamp"))
            .withColumn("duracao_h", F.lit(None).cast("double"))
            .withColumn("duracao_observada_h", F.lit(None).cast("double"))
            .withColumn("precisao_fim_min", F.lit(None).cast("double"))
            .withColumn("_ingested_at", F.current_timestamp()))


def calcular_encerramento(historico: DataFrame, snapshots: DataFrame) -> DataFrame:
    """Para cada localidade: encerrada se houve coleta DEPOIS da última vez em que apareceu.

    - data_fim_estimada: primeira coleta em que ela já não aparecia (limite superior do fim);
    - precisao_fim_min: intervalo entre a última coleta em que apareceu e essa coleta;
    - duracao_h: início informado pela Copel -> fim estimado (ou última coleta, se em andamento);
    - duracao_observada_h: primeira coleta em que apareceu -> fim estimado. Não depende do
      campo de início da Copel; é um limite inferior (subestima o que começou antes da
      primeira coleta do pipeline).
    """
    proximas = snapshots.select(
        F.col("data_snapshot").alias("ultimo_visto"),
        F.lead("data_snapshot").over(Window.orderBy("data_snapshot")).alias("_proxima"))
    segundos = lambda fim, ini: F.unix_timestamp(fim) - F.unix_timestamp(ini)  # noqa: E731
    fim = F.coalesce("_proxima", "ultimo_visto")
    return (historico.select("chave_detalhe", "data_inicio", "primeiro_visto", "ultimo_visto")
            .join(proximas, "ultimo_visto", "left")
            .select(
                "chave_detalhe",
                F.col("_proxima").isNotNull().alias("encerrada"),
                F.col("_proxima").alias("data_fim_estimada"),
                F.round(segundos(fim, "data_inicio") / 3600.0, 2).alias("duracao_h"),
                F.round(segundos(fim, "primeiro_visto") / 3600.0, 2).alias("duracao_observada_h"),
                F.round(segundos("_proxima", "ultimo_visto") / 60.0, 1).alias("precisao_fim_min")))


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
