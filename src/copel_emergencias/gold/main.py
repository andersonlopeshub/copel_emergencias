"""Camada Gold COPEL: consolidação analítica a partir da silver.

Convertido do notebook "Gold Copel.ipynb".

| Tabela gold                       | Conteúdo                                              | Origem                              |
| --------------------------------- | ----------------------------------------------------- | ----------------------------------- |
| <catalog>.gold.eventos            | 1 linha por ocorrência (id_ocorrencia)                | silver.interrupcoes                 |
| <catalog>.gold.resumo_distrital   | 1 linha por distrital Copel, com equipes alocadas     | gold.eventos + silver.equipes       |
| <catalog>.gold.resumo_municipio   | 1 linha por município, com população e coordenadas   | silver.interrupcoes + silver.populacao |

As tabelas são recriadas a cada execução (CREATE OR REPLACE): o pipeline é
idempotente e reflete sempre o último estado da silver.
"""


from pyspark.sql import SparkSession

from copel_emergencias.config import ler_config
from copel_emergencias.log import obter_logger
from copel_emergencias.qualidade import REGRAS_GOLD, avaliar, exigir_aprovacao, registrar

log = obter_logger("gold")


def criar_eventos(spark, catalog):
    """1 linha por ocorrência, consolidando as localidades (1 por bairro na silver).
    qtd_consumidores é somado por localidade."""
    spark.sql(f"""
        CREATE OR REPLACE TABLE {catalog}.gold.eventos
        COMMENT '1 linha por ocorrência de interrupção (estado atual): localidades, consumidores e durações consolidados'
        AS
        WITH detalhes AS (
          SELECT *,
                 round((unix_timestamp(data_snapshot) - unix_timestamp(data_inicio)) / 3600.0, 1) AS duracao_decorrida_h,
                 CASE WHEN previsao_restabelecimento IS NOT NULL
                      THEN round((unix_timestamp(previsao_restabelecimento) - unix_timestamp(data_inicio)) / 3600.0, 1)
                 END AS duracao_prevista_h
          FROM {catalog}.silver.interrupcoes
        )
        SELECT id_ocorrencia,
               min(numero_sequencial)          AS numero_sequencial,
               min(distrital)                  AS distrital,
               min(bsc)                        AS bsc,
               collect_set(municipio)          AS municipios,
               collect_set(bairro)             AS bairros,
               count(*)                        AS qtd_localidades,
               sum(qtd_consumidores)           AS qtd_consumidores,
               min(tipo_principal)             AS tipo_principal,
               min(tipo_interrupcao)           AS tipo_interrupcao,
               min(tipo_evento)                AS tipo_evento,
               bool_or(eh_programada)          AS eh_programada,
               min(faixa_duracao)              AS faixa_duracao,
               min(data_inicio)                AS data_inicio,
               max(previsao_restabelecimento)  AS previsao_restabelecimento,
               collect_set(status_equipe)      AS status_equipe,
               round(avg(latitude), 6)         AS latitude,
               round(avg(longitude), 6)        AS longitude,
               max(duracao_decorrida_h)        AS duracao_decorrida_h,
               max(duracao_prevista_h)         AS duracao_prevista_h,
               max(data_snapshot)              AS data_snapshot
        FROM detalhes
        GROUP BY id_ocorrencia
    """)
    log.info(f"{catalog}.gold.eventos recriada.")


def criar_resumo_distrital(spark, catalog):
    """Resumo por distrital (região Copel). FULL OUTER mantém distritais com equipes
    alocadas mas sem interrupções no momento."""
    spark.sql(f"""
        CREATE OR REPLACE TABLE {catalog}.gold.resumo_distrital
        COMMENT 'Interrupções e equipes por distrital Copel (estado atual), derivada da silver'
        AS
        WITH eventos_por_distrital AS (
          SELECT distrital,
                 count(*)                             AS eventos,
                 sum(qtd_localidades)                 AS localidades,
                 sum(qtd_consumidores)                AS consumidores_afetados,
                 round(avg(duracao_decorrida_h), 1)   AS duracao_media_h,
                 max(duracao_decorrida_h)             AS duracao_maxima_h,
                 sum(CASE WHEN duracao_decorrida_h > 24 THEN 1 ELSE 0 END) AS eventos_acima_24h,
                 round(avg(duracao_prevista_h), 1)    AS duracao_prevista_media_h,
                 max(data_snapshot)                   AS data_snapshot
          FROM {catalog}.gold.eventos
          GROUP BY distrital
        ),
        municipios_por_distrital AS (
          SELECT ev.distrital, count(DISTINCT m) AS municipios
          FROM {catalog}.gold.eventos ev
          LATERAL VIEW explode(ev.municipios) mun AS m
          GROUP BY ev.distrital
        ),
        equipes_por_distrital AS (
          SELECT distrital, count(*) AS equipes
          FROM {catalog}.silver.equipes
          GROUP BY distrital
        )
        SELECT coalesce(e.distrital, q.distrital)    AS distrital,
               coalesce(e.eventos, 0)                AS eventos,
               coalesce(e.localidades, 0)            AS localidades,
               coalesce(mu.municipios, 0)            AS municipios,
               coalesce(e.consumidores_afetados, 0)  AS consumidores_afetados,
               e.duracao_media_h,
               e.duracao_maxima_h,
               coalesce(e.eventos_acima_24h, 0)      AS eventos_acima_24h,
               e.duracao_prevista_media_h,
               coalesce(q.equipes, 0)                AS equipes,
               e.data_snapshot
        FROM eventos_por_distrital e
        FULL OUTER JOIN municipios_por_distrital mu ON mu.distrital = e.distrital
        FULL OUTER JOIN equipes_por_distrital q      ON q.distrital  = coalesce(e.distrital, mu.distrital)
        ORDER BY consumidores_afetados DESC
    """)
    log.info(f"{catalog}.gold.resumo_distrital recriada.")


def criar_resumo_municipio(spark, catalog):
    """Resumo por município, enriquecido com a população (silver.populacao).
    Ocorrência que atinge vários municípios conta em cada um deles.
    Unidades: consumidores = unidades consumidoras afetadas; populacao = habitantes."""
    spark.sql(f"""
        CREATE OR REPLACE TABLE {catalog}.gold.resumo_municipio
        COMMENT 'Interrupções por município do Paraná, com população e coordenadas (estado atual)'
        AS
        WITH inter AS (
          SELECT municipio,
                 min(distrital)                                   AS distrital,
                 count(DISTINCT id_ocorrencia)                    AS eventos,
                 count(*)                                         AS localidades,
                 sum(qtd_consumidores)                            AS consumidores_afetados,
                 round(max((unix_timestamp(data_snapshot) - unix_timestamp(data_inicio)) / 3600.0), 1) AS duracao_maxima_h,
                 max(data_snapshot)                               AS data_snapshot
          FROM {catalog}.silver.interrupcoes
          GROUP BY municipio
        )
        SELECT i.municipio,
               i.distrital,
               i.eventos,
               i.localidades,
               i.consumidores_afetados,
               i.duracao_maxima_h,
               p.populacao,
               p.lat,
               p.lon,
               i.data_snapshot
        FROM inter i
        LEFT JOIN {catalog}.silver.populacao p ON p.municipio = i.municipio
        ORDER BY consumidores_afetados DESC
    """)
    log.info(f"{catalog}.gold.resumo_municipio recriada.")


def verificar(spark, catalog):
    """A gold fecha com a silver no mesmo snapshot?
    Esperado: eventos = ids distintos da silver; consumidores iguais em todas as visões.
    resumo_municipio soma mais eventos porque uma ocorrência pode atingir vários
    municípios (conta em cada um)."""
    spark.sql(f"""
        SELECT
          (SELECT count(*)                      FROM {catalog}.gold.eventos)               AS gold_eventos,
          (SELECT count(DISTINCT id_ocorrencia) FROM {catalog}.silver.interrupcoes)        AS silver_ids,
          (SELECT sum(qtd_consumidores)         FROM {catalog}.gold.eventos)               AS gold_consumidores,
          (SELECT sum(qtd_consumidores)         FROM {catalog}.silver.interrupcoes)        AS silver_consumidores,
          (SELECT sum(eventos)                  FROM {catalog}.gold.resumo_distrital)      AS distrital_eventos,
          (SELECT sum(consumidores_afetados)    FROM {catalog}.gold.resumo_distrital)      AS distrital_consumidores,
          (SELECT sum(eventos)                  FROM {catalog}.gold.resumo_municipio)      AS municipio_eventos,
          (SELECT sum(consumidores_afetados)    FROM {catalog}.gold.resumo_municipio)      AS municipio_consumidores,
          (SELECT count(*) FROM {catalog}.gold.resumo_municipio WHERE populacao IS NULL)   AS municipios_sem_populacao,
          (SELECT max(data_snapshot)            FROM {catalog}.gold.eventos)               AS ultimo_snapshot
    """).show(vertical=True, truncate=False)


def main(argv=None):
    cfg = ler_config("Camada gold COPEL", argv)
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    criar_eventos(spark, cfg.catalog)
    criar_resumo_distrital(spark, cfg.catalog)
    criar_resumo_municipio(spark, cfg.catalog)
    verificar(spark, cfg.catalog)

    resultados = avaliar(spark, REGRAS_GOLD, cfg.nome_completo)
    registrar(spark, cfg.tabela_qualidade, "gold", resultados)
    exigir_aprovacao(resultados)


if __name__ == "__main__":
    main()
