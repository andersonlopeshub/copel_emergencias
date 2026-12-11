from datetime import UTC, datetime

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from copel_emergencias import esquemas
from copel_emergencias import transformacoes as T


def com_auditoria(schema_json):
    """Schema de uma linha bronze: contrato + data_snapshot + _source_file.
    (Novo StructType: StructType.add() alteraria o schema compartilhado do contrato.)"""
    return StructType(schema_json.fields + [StructField("data_snapshot", TimestampType()),
                                            StructField("_source_file", StringType())])

SNAP_1 = datetime(2026, 12, 11, 7, 0, 0, tzinfo=UTC)
SNAP_2 = datetime(2026, 12, 11, 7, 15, 0, tzinfo=UTC)


def utc(coluna):
    """Timestamp como texto UTC (o collect do PySpark converteria para o fuso da máquina)."""
    return F.date_format(coluna, "yyyy-MM-dd HH:mm:ss")


def ocorrencia(id_, bairro, consumidores=10, inicio="2026-12-11 00:30:00", lat=-23.3):
    return {"id_ocorrencia": id_, "numero_sequencial": id_, "distrital": "DNRT", "bsc": "BSC1",
            "municipio": "LONDRINA", "bairro": bairro, "latitude": lat, "longitude": -51.1,
            "tipo_principal": "EMERGENCIA", "tipo_interrupcao": "NAO_PROGRAMADA",
            "tipo_evento": "EMERGENCIA", "eh_programada": False, "faixa_duracao": "6h_12h",
            "data_inicio": inicio, "previsao_restabelecimento": None, "status_equipe": "Designada",
            "tem_nds": False, "qtd_consumidores": consumidores, "equipe_id": "LO1"}


def bronze_mapa(spark, linhas):
    """Linhas da bronze interrupcoes_raw: [(data_snapshot, [ocorrencias], [equipes])]."""
    schema = com_auditoria(esquemas.MAPA_POLIGONOS)
    dados = [{"equipes": eq, "media_equipes_24h": 1, "ocorrencias": oc, "pico_equipes_24h": 2,
              "data_snapshot": snap, "_source_file": f"arq_{snap:%H%M}.json"} for snap, oc, eq in linhas]
    return spark.createDataFrame(dados, schema)


def test_data_snapshot_vem_do_nome_do_arquivo(spark):
    df = spark.createDataFrame(
        [("/Volumes/c/bronze/landing/interrupcoes/fonte=x/ano=2026/mes=12/dia=11/"
          "snapshot=2026-12-11T07-06-03.json",)], "arquivo string")
    valor = df.select(utc(T.data_snapshot_do_arquivo(F.col("arquivo"))).alias("d")).first().d
    assert valor == "2026-12-11 07:06:03"


def test_ocorrencias_limpas_uma_linha_por_localidade(spark):
    bronze = bronze_mapa(spark, [(SNAP_1, [ocorrencia("A", "CENTRO"), ocorrencia("A", "VILA")], [])])
    limpo = T.ocorrencias_limpas(bronze).collect()

    assert len(limpo) == 2
    assert {r.bairro for r in limpo} == {"CENTRO", "VILA"}
    assert len({r.chave_detalhe for r in limpo}) == 2, "chave_detalhe distingue os bairros"
    inicio = T.ocorrencias_limpas(bronze).select(utc("data_inicio").alias("d")).first().d
    assert inicio == "2026-12-11 06:30:00", "data_inicio da API (UTC-6) convertida para UTC"


def test_pontos_do_mesmo_bairro_sao_somados(spark):
    # A API publica 1 linha por ponto: 2 pontos no mesmo bairro = 1 localidade
    bronze = bronze_mapa(spark, [(SNAP_1, [ocorrencia("A", "RURAL", 4, lat=-22.90),
                                           ocorrencia("A", "RURAL", 14, lat=-22.94)], [])])
    linha = T.ocorrencias_limpas(bronze).collect()

    assert len(linha) == 1
    assert linha[0].qtd_consumidores == 18 and linha[0].qtd_pontos == 2
    assert linha[0].latitude == -22.92, "centróide dos pontos"


def test_ponto_repetido_pela_api_conta_uma_vez(spark):
    # Falha da API (11/12/2026 07:49): mesma linha duas vezes, só data_inicio difere em 1s
    bronze = bronze_mapa(spark, [(SNAP_1, [ocorrencia("A", "RURAL", 3, "2026-12-10 13:43:16"),
                                           ocorrencia("A", "RURAL", 3, "2026-12-10 13:43:17")], [])])
    linha = T.ocorrencias_limpas(bronze).collect()

    assert len(linha) == 1
    assert linha[0].qtd_consumidores == 3 and linha[0].qtd_pontos == 1


def test_chave_nao_muda_quando_a_copel_altera_o_inicio(spark):
    bronze = bronze_mapa(spark, [(SNAP_1, [ocorrencia("A", "RURAL", inicio="2026-12-08 13:36:16")], []),
                                 (SNAP_2, [ocorrencia("A", "RURAL", inicio="2026-12-09 11:14:18")], [])])
    chaves = {r.chave_detalhe for r in T.ocorrencias_limpas(bronze).collect()}
    assert len(chaves) == 1


def test_estado_atual_usa_so_o_ultimo_snapshot(spark):
    # "A" estava no 1º snapshot e foi resolvida; no 2º só existe "B"
    bronze = bronze_mapa(spark, [
        (SNAP_1, [ocorrencia("A", "CENTRO")], []),
        (SNAP_2, [ocorrencia("B", "VILA")], []),
    ])
    estado = T.ocorrencias_limpas(T.apenas_ultimo_snapshot(bronze)).collect()

    assert [r.id_ocorrencia for r in estado] == ["B"]


def test_ultima_versao_mantem_o_snapshot_mais_recente(spark):
    bronze = bronze_mapa(spark, [
        (SNAP_1, [ocorrencia("A", "CENTRO", consumidores=10)], []),
        (SNAP_2, [ocorrencia("A", "CENTRO", consumidores=25)], []),
    ])
    dedup = T.ultima_versao(T.ocorrencias_limpas(bronze), ["chave_detalhe"]).collect()

    assert len(dedup) == 1
    assert dedup[0].qtd_consumidores == 25


def test_equipes_limpas(spark):
    equipe = {"bsc": "B", "cod_equipe": "LO1", "compartilhada": False, "distrital": "DNRT",
              "municipio": "LONDRINA", "municipios": ["LONDRINA", "CAMBE"]}
    limpo = T.equipes_limpas(bronze_mapa(spark, [(SNAP_1, [], [equipe])])).collect()

    assert [(r.cod_equipe, r.municipios) for r in limpo] == [("LO1", ["LONDRINA", "CAMBE"])]


def test_contingencia_converte_atualizacao_para_utc(spark):
    schema = com_auditoria(esquemas.CONTINGENCIA)
    bronze = spark.createDataFrame([{
        "atualizacao": "2026-12-11 06:24:00+00:00", "base": "COPEL", "chaves": 44, "chi_acumulado": 1,
        "consumidores": 3329, "distrital": "", "emergencias": 614, "equipes": 64,
        "equipes_disponiveis": 58, "nivel": "branco", "percentual": 87,
        "data_snapshot": SNAP_1, "_source_file": "a.json"}], schema)

    linha = T.contingencia_limpa(bronze).withColumn("atualizacao_utc", utc("atualizacao_utc")).first()
    assert linha.atualizacao_utc == "2026-12-11 06:24:00"
    assert linha.nivel == "branco"


def test_ddl_bronze_segue_o_contrato():
    ddl = esquemas.ddl_bronze(esquemas.CONTINGENCIA)
    colunas = esquemas.colunas_bronze(esquemas.CONTINGENCIA)

    assert "nivel string" in ddl and "_rescued_data STRING" in ddl
    assert colunas[-4:] == ["_rescued_data", "data_snapshot", "_source_file", "_ingested_at"]
    assert {"ano", "mes", "dia"} <= set(colunas)
