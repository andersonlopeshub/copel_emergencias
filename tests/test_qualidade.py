from datetime import UTC, datetime

import pytest
from pyspark.sql import functions as F

from copel_emergencias import qualidade as Q
from copel_emergencias import transformacoes as T

SNAP = datetime(2026, 12, 11, 7, 0, 0, tzinfo=UTC)
COLUNAS = ("chave_detalhe string, id_ocorrencia string, municipio string, latitude double, "
           "longitude double, faixa_duracao string, data_inicio timestamp, qtd_consumidores bigint, "
           "data_snapshot timestamp")


def visao(nome):
    """Nas regras, {silver.interrupcoes} vira a visão temporária silver_interrupcoes."""
    return nome.replace(".", "_")


def interrupcoes(spark, linhas):
    """linhas: (chave, faixa, horas desde o início, consumidores)."""
    dados = [(chave, "ID" + chave, "LONDRINA", -23.3, -51.1, faixa,
              datetime.fromtimestamp(SNAP.timestamp() - horas * 3600, UTC), consumidores, SNAP)
             for chave, faixa, horas, consumidores in linhas]
    spark.createDataFrame(dados, COLUNAS).createOrReplaceTempView("silver_interrupcoes")


def resultado(spark, nome_regra):
    regra = next(r for r in Q.REGRAS_SILVER if r.nome == nome_regra)
    return Q.avaliar(spark, [regra], visao)[0]


def test_horario_da_api_e_convertido_de_utc_menos_6(spark):
    df = spark.createDataFrame([("2026-12-11 01:11:19",)], "inicio string")
    valor = df.select(F.date_format(T.horario_api_em_utc("inicio"), "yyyy-MM-dd HH:mm:ss").alias("v"))
    assert valor.first().v == "2026-12-11 07:11:19"


def test_faixa_duracao_coerente_aprova_duracoes_dentro_da_faixa(spark):
    interrupcoes(spark, [("a", "ate_1h", 0.5, 1), ("b", "6h_12h", 7, 1), ("c", "mais_48h", 80, 1)])
    assert resultado(spark, "faixa_duracao_coerente").aprovada


def test_faixa_duracao_coerente_detecta_fuso_errado(spark):
    # Como se o fuso estivesse errado em 6h: todas as durações caem fora da faixa
    interrupcoes(spark, [("a", "ate_1h", 6.5, 1), ("b", "6h_12h", 13, 1), ("c", "3h_6h", 9, 1)])
    r = resultado(spark, "faixa_duracao_coerente")
    assert r.violadas == 3 and not r.aprovada


def test_inicio_no_futuro_e_erro(spark):
    interrupcoes(spark, [("a", "ate_1h", -2, 1)])  # começou 2h DEPOIS da coleta
    r = resultado(spark, "inicio_nao_no_futuro")
    assert not r.aprovada
    with pytest.raises(Q.ErroQualidade, match="inicio_nao_no_futuro"):
        Q.exigir_aprovacao([r])


def test_chave_detalhe_duplicada_e_detectada(spark):
    interrupcoes(spark, [("a", "ate_1h", 0.5, 1), ("a", "ate_1h", 0.5, 1)])
    assert resultado(spark, "chave_detalhe_unica").violadas == 1


def test_alerta_nao_falha_o_job(spark):
    regra = Q.Regra("teste", "alerta de exemplo", "silver.interrupcoes", "true", severidade="alerta")
    interrupcoes(spark, [("a", "ate_1h", 0.5, 1)])
    resultados = Q.avaliar(spark, [regra], visao)
    assert not resultados[0].aprovada
    Q.exigir_aprovacao(resultados)  # não levanta exceção


def test_quarentena_separa_linhas_invalidas(spark):
    df = spark.createDataFrame(
        [("ok", datetime(2026, 12, 11, tzinfo=UTC), 5),
         (None, datetime(2026, 12, 11, tzinfo=UTC), 5),
         ("neg", datetime(2026, 12, 11, tzinfo=UTC), -1),
         ("sem_data", None, 3)],
        "id_ocorrencia string, data_inicio timestamp, qtd_consumidores bigint")
    validas, quarentena = T.separar_quarentena(df)

    assert [r.id_ocorrencia for r in validas.collect()] == ["ok"]
    assert "motivo" not in validas.columns
    motivos = {r.id_ocorrencia: r.motivo for r in quarentena.collect()}
    assert motivos == {None: "id_ocorrencia_nulo", "neg": "consumidores_negativos",
                       "sem_data": "data_inicio_invalida"}


def test_resolver_sql_troca_marcadores():
    sql = Q.resolver_sql("SELECT * FROM {silver.interrupcoes} JOIN {gold.eventos}", lambda t: f"cat.{t}")
    assert sql == "SELECT * FROM cat.silver.interrupcoes JOIN cat.gold.eventos"
