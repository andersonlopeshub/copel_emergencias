from datetime import UTC, datetime, timedelta

from pyspark.sql import functions as F

from copel_emergencias import transformacoes as T

T0 = datetime(2026, 12, 11, 6, 0, 0, tzinfo=UTC)
SNAPS = [T0 + timedelta(minutes=15 * i) for i in range(4)]  # 06:00, 06:15, 06:30, 06:45


def detalhe(spark, linhas):
    """linhas: (chave, snapshot, consumidores). Início de todas: 05:00 UTC."""
    colunas = ["chave_detalhe", *T.ATRIBUTOS_HISTORICO, "data_snapshot"]
    dados = []
    for chave, snap, consumidores in linhas:
        valores = dict.fromkeys(T.ATRIBUTOS_HISTORICO)
        valores.update(id_ocorrencia="ID" + chave, distrital="DNRT", municipio="LONDRINA",
                       data_inicio=T0 - timedelta(hours=1), qtd_consumidores=consumidores,
                       _source_file=f"{snap:%H%M}.json")
        dados.append((chave, *[valores[c] for c in T.ATRIBUTOS_HISTORICO], snap))
    tipos = {"latitude": "double", "longitude": "double", "eh_programada": "boolean", "tem_nds": "boolean",
             "data_inicio": "timestamp", "previsao_restabelecimento": "timestamp",
             "qtd_consumidores": "bigint", "qtd_pontos": "bigint", "data_snapshot": "timestamp"}
    schema = ", ".join(f"{c} {tipos.get(c, 'string')}" for c in colunas)
    return spark.createDataFrame(dados, schema)


def snapshots(spark, momentos):
    return spark.createDataFrame([(m,) for m in momentos], "data_snapshot timestamp")


def test_consolidar_guarda_primeira_e_ultima_coleta(spark):
    df = detalhe(spark, [("a", SNAPS[0], 10), ("a", SNAPS[1], 30), ("a", SNAPS[2], 20)])
    linha = T.consolidar_por_chave(df).select(
        F.date_format("primeiro_visto", "HH:mm").alias("primeiro"),
        F.date_format("ultimo_visto", "HH:mm").alias("ultimo"),
        "max_consumidores", "qtd_consumidores", "encerrada").first()

    assert (linha.primeiro, linha.ultimo) == ("06:00", "06:30")
    assert linha.max_consumidores == 30, "maior número de consumidores já visto"
    assert linha.qtd_consumidores == 20, "atributos da última coleta"
    assert linha.encerrada is False


def test_historico_guarda_o_menor_inicio_informado(spark):
    df = detalhe(spark, [("a", SNAPS[0], 5), ("a", SNAPS[1], 5)])
    # A Copel "adiantou" o início na segunda coleta
    df = df.withColumn("data_inicio", F.when(F.col("data_snapshot") == F.lit(SNAPS[1]),
                                             F.col("data_inicio") + F.expr("INTERVAL 3 HOURS"))
                       .otherwise(F.col("data_inicio")))
    inicio = T.consolidar_por_chave(df).select(F.date_format("data_inicio", "HH:mm").alias("i")).first().i
    assert inicio == "05:00"


def test_localidade_que_sumiu_esta_encerrada_no_proximo_snapshot(spark):
    # "a" visto até 06:15 e sumiu em 06:30; "b" continua aparecendo na última coleta (06:45)
    hist = T.consolidar_por_chave(detalhe(spark, [
        ("a", SNAPS[0], 5), ("a", SNAPS[1], 5),
        ("b", SNAPS[0], 5), ("b", SNAPS[3], 5),
    ]))
    fim = {r.chave_detalhe: r for r in T.calcular_encerramento(hist, snapshots(spark, SNAPS))
           .withColumn("fim", F.date_format("data_fim_estimada", "HH:mm")).collect()}

    assert fim["a"].encerrada is True
    assert fim["a"].fim == "06:30"
    assert fim["a"].duracao_h == 1.5          # início 05:00 -> fim estimado 06:30
    assert fim["a"].precisao_fim_min == 15.0  # sumiu entre 06:15 e 06:30
    assert fim["a"].duracao_observada_h == 0.5  # vista desde 06:00 -> fim 06:30

    assert fim["b"].encerrada is False
    assert fim["b"].fim is None
    assert fim["b"].duracao_h == 1.75         # em andamento: 05:00 -> última coleta 06:45


def test_precisao_reflete_falha_na_coleta(spark):
    # Pipeline parado entre 06:15 e 08:15: o fim só é conhecido com 2h de precisão
    momentos = [SNAPS[0], SNAPS[1], SNAPS[1] + timedelta(hours=2)]
    hist = T.consolidar_por_chave(detalhe(spark, [("a", SNAPS[1], 5)]))
    linha = T.calcular_encerramento(hist, snapshots(spark, momentos)).first()

    assert linha.encerrada is True
    assert linha.precisao_fim_min == 120.0


def test_snapshots_do_lote(spark):
    bronze = spark.createDataFrame(
        [(SNAPS[0], [1, 2, 3]), (SNAPS[1], [1])], "data_snapshot timestamp, ocorrencias array<int>")
    linhas = sorted(r.qtd_localidades for r in T.snapshots_do_lote(bronze).collect())
    assert linhas == [1, 3]
