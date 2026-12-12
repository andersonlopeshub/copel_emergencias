"""Camada Gold COPEL: visões analíticas a partir da silver.

| Tabela gold                     | Conteúdo                                                       | Origem                      |
| ------------------------------- | -------------------------------------------------------------- | --------------------------- |
| <catalog>.gold.eventos          | Estado atual: 1 linha por ocorrência em andamento              | silver.interrupcoes         |
| <catalog>.gold.resumo_distrital | Estado atual por distrital, com equipes alocadas               | gold.eventos + silver.equipes |
| <catalog>.gold.resumo_municipio | Estado atual por município, com população e coordenadas        | silver.interrupcoes + silver.populacao |
| <catalog>.gold.historico_eventos| Histórico: 1 linha por ocorrência já vista, com duração real   | silver.interrupcoes_historico |
| <catalog>.gold.indicadores_diarios | Histórico por dia de início (Brasília) e distrital          | gold.historico_eventos      |

Cada tabela tem definição fixa (colunas comentadas = dicionário de dados) e é
atualizada com INSERT OVERWRITE: comentários, tags e histórico Delta são preservados.
"""

from pyspark.sql import SparkSession

from copel_emergencias.config import Config, ler_config
from copel_emergencias.esquemas import VERSAO_SCHEMA
from copel_emergencias.governanca import aplicar_tags
from copel_emergencias.log import obter_logger
from copel_emergencias.migracoes import PROPRIEDADE_VERSAO
from copel_emergencias.qualidade import REGRAS_GOLD, avaliar, exigir_aprovacao, registrar

log = obter_logger("gold")

DURACAO_ATE_COLETA = "(unix_timestamp(data_snapshot) - unix_timestamp(data_inicio)) / 3600.0"

# tabela -> (comentário da tabela, colunas com comentário, consulta)
TABELAS = {
    "eventos": (
        "Interrupções em andamento (estado atual): 1 linha por ocorrência, localidades consolidadas",
        """
          id_ocorrencia              STRING        COMMENT 'Identificador da ocorrência na Copel',
          numero_sequencial          STRING,
          distrital                  STRING        COMMENT 'Distrital Copel (região de atendimento)',
          bsc                        STRING        COMMENT 'Base de serviço da Copel',
          municipios                 ARRAY<STRING> COMMENT 'Municípios atingidos',
          bairros                    ARRAY<STRING> COMMENT 'Bairros atingidos',
          qtd_localidades            BIGINT        COMMENT 'Localidades (município + bairro) atingidas',
          qtd_consumidores           BIGINT        COMMENT 'Unidades consumidoras afetadas (soma das localidades)',
          tipo_principal             STRING        COMMENT 'EMERGENCIA ou INTERRUPCAO',
          tipo_interrupcao           STRING        COMMENT 'PROGRAMADA ou NAO_PROGRAMADA',
          tipo_evento                STRING,
          eh_programada              BOOLEAN,
          faixa_duracao              STRING        COMMENT 'Faixa de duração publicada pela Copel',
          data_inicio                TIMESTAMP     COMMENT 'Início informado pela Copel (UTC); o campo muda entre coletas',
          data_inicio_brasilia       TIMESTAMP     COMMENT 'data_inicio no horário de Brasília',
          previsao_restabelecimento  TIMESTAMP     COMMENT 'Previsão de volta da energia (UTC), quando informada',
          status_equipe              ARRAY<STRING> COMMENT 'Andamentos do atendimento nas localidades',
          latitude                   DOUBLE        COMMENT 'Centróide das localidades',
          longitude                  DOUBLE        COMMENT 'Centróide das localidades',
          duracao_decorrida_h        DOUBLE        COMMENT 'Horas desde o início até a última coleta',
          duracao_prevista_h         DOUBLE        COMMENT 'Horas do início até a previsão de restabelecimento',
          data_snapshot              TIMESTAMP     COMMENT 'Coleta da API (UTC)'
        """,
        """
        WITH detalhes AS (
          SELECT *,
                 round({duracao}, 1) AS duracao_decorrida_h,
                 CASE WHEN previsao_restabelecimento IS NOT NULL
                      THEN round((unix_timestamp(previsao_restabelecimento) - unix_timestamp(data_inicio)) / 3600.0, 1)
                 END AS duracao_prevista_h
          FROM {silver}.interrupcoes
        )
        SELECT id_ocorrencia,
               min(numero_sequencial)          AS numero_sequencial,
               min(distrital)                  AS distrital,
               min(bsc)                        AS bsc,
               array_sort(collect_set(municipio)) AS municipios,
               array_sort(collect_set(bairro)) AS bairros,
               count(*)                        AS qtd_localidades,
               sum(qtd_consumidores)           AS qtd_consumidores,
               min(tipo_principal)             AS tipo_principal,
               min(tipo_interrupcao)           AS tipo_interrupcao,
               min(tipo_evento)                AS tipo_evento,
               bool_or(eh_programada)          AS eh_programada,
               min_by(faixa_duracao, data_inicio) AS faixa_duracao,
               min(data_inicio)                AS data_inicio,
               from_utc_timestamp(min(data_inicio), 'America/Sao_Paulo') AS data_inicio_brasilia,
               max(previsao_restabelecimento)  AS previsao_restabelecimento,
               array_sort(collect_set(status_equipe)) AS status_equipe,
               round(avg(latitude), 6)         AS latitude,
               round(avg(longitude), 6)        AS longitude,
               max(duracao_decorrida_h)        AS duracao_decorrida_h,
               max(duracao_prevista_h)         AS duracao_prevista_h,
               max(data_snapshot)              AS data_snapshot
        FROM detalhes
        GROUP BY id_ocorrencia
        """,
    ),
    "resumo_distrital": (
        "Interrupções e equipes por distrital Copel (estado atual)",
        """
          distrital                  STRING    COMMENT 'Distrital Copel (região de atendimento)',
          eventos                    BIGINT    COMMENT 'Ocorrências em andamento',
          localidades                BIGINT    COMMENT 'Localidades atingidas',
          municipios                 BIGINT    COMMENT 'Municípios atingidos',
          consumidores_afetados      BIGINT    COMMENT 'Unidades consumidoras afetadas',
          duracao_media_h            DOUBLE    COMMENT 'Duração média decorrida (h) das ocorrências em andamento',
          duracao_maxima_h           DOUBLE    COMMENT 'Maior duração decorrida (h)',
          eventos_acima_24h          BIGINT    COMMENT 'Ocorrências em andamento há mais de 24h',
          duracao_prevista_media_h   DOUBLE    COMMENT 'Duração prevista média (h), quando há previsão',
          equipes                    BIGINT    COMMENT 'Equipes de emergência alocadas',
          data_snapshot              TIMESTAMP COMMENT 'Coleta da API (UTC)'
        """,
        """
        WITH eventos_por_distrital AS (
          SELECT distrital,
                 count(*)                             AS eventos,
                 sum(qtd_localidades)                 AS localidades,
                 sum(qtd_consumidores)                AS consumidores_afetados,
                 round(avg(duracao_decorrida_h), 1)   AS duracao_media_h,
                 max(duracao_decorrida_h)             AS duracao_maxima_h,
                 count_if(duracao_decorrida_h > 24)   AS eventos_acima_24h,
                 round(avg(duracao_prevista_h), 1)    AS duracao_prevista_media_h,
                 max(data_snapshot)                   AS data_snapshot
          FROM {gold}.eventos
          GROUP BY distrital
        ),
        municipios_por_distrital AS (
          SELECT distrital, count(DISTINCT m) AS municipios
          FROM {gold}.eventos LATERAL VIEW explode(municipios) mun AS m
          GROUP BY distrital
        ),
        equipes_por_distrital AS (
          SELECT distrital, count(*) AS equipes, max(data_snapshot) AS data_snapshot
          FROM {silver}.equipes
          GROUP BY distrital
        )
        SELECT coalesce(e.distrital, q.distrital)               AS distrital,
               coalesce(e.eventos, 0)                           AS eventos,
               coalesce(e.localidades, 0)                       AS localidades,
               coalesce(mu.municipios, 0)                       AS municipios,
               coalesce(e.consumidores_afetados, 0)             AS consumidores_afetados,
               e.duracao_media_h,
               e.duracao_maxima_h,
               coalesce(e.eventos_acima_24h, 0)                 AS eventos_acima_24h,
               e.duracao_prevista_media_h,
               coalesce(q.equipes, 0)                           AS equipes,
               coalesce(e.data_snapshot, q.data_snapshot)       AS data_snapshot
        FROM eventos_por_distrital e
        LEFT JOIN municipios_por_distrital mu ON mu.distrital = e.distrital
        FULL OUTER JOIN equipes_por_distrital q ON q.distrital = e.distrital
        """,
    ),
    "resumo_municipio": (
        "Interrupções por município do Paraná, com população e coordenadas (estado atual)",
        """
          municipio                  STRING    COMMENT 'Município',
          distrital                  STRING    COMMENT 'Distrital Copel',
          eventos                    BIGINT    COMMENT 'Ocorrências em andamento no município',
          localidades                BIGINT    COMMENT 'Localidades (bairros) atingidas',
          consumidores_afetados      BIGINT    COMMENT 'Unidades consumidoras afetadas',
          duracao_maxima_h           DOUBLE    COMMENT 'Maior duração decorrida (h)',
          populacao                  BIGINT    COMMENT 'Habitantes (não confundir com unidades consumidoras)',
          lat                        DOUBLE,
          lon                        DOUBLE,
          data_snapshot              TIMESTAMP COMMENT 'Coleta da API (UTC)'
        """,
        """
        WITH inter AS (
          SELECT municipio,
                 min(distrital)                    AS distrital,
                 count(DISTINCT id_ocorrencia)     AS eventos,
                 count(*)                          AS localidades,
                 sum(qtd_consumidores)             AS consumidores_afetados,
                 round(max({duracao}), 1)          AS duracao_maxima_h,
                 max(data_snapshot)                AS data_snapshot
          FROM {silver}.interrupcoes
          GROUP BY municipio
        )
        SELECT i.municipio, i.distrital, i.eventos, i.localidades, i.consumidores_afetados,
               i.duracao_maxima_h, p.populacao, p.lat, p.lon, i.data_snapshot
        FROM inter i
        LEFT JOIN {silver}.populacao p ON p.municipio = i.municipio
        """,
    ),
    "historico_eventos": (
        "Histórico de ocorrências com duração real estimada (fim = coleta em que sumiu da API)",
        """
          id_ocorrencia              STRING        COMMENT 'Identificador da ocorrência na Copel',
          distrital                  STRING        COMMENT 'Distrital Copel (região de atendimento)',
          municipios                 ARRAY<STRING> COMMENT 'Municípios atingidos',
          bairros                    ARRAY<STRING> COMMENT 'Bairros atingidos',
          localidades                BIGINT        COMMENT 'Localidades atingidas',
          consumidores_afetados      BIGINT        COMMENT 'Unidades consumidoras afetadas (maior valor visto por localidade)',
          tipo_principal             STRING        COMMENT 'EMERGENCIA ou INTERRUPCAO',
          eh_programada              BOOLEAN,
          data_inicio                TIMESTAMP     COMMENT 'Menor início já informado pela Copel (UTC)',
          data_inicio_brasilia       TIMESTAMP     COMMENT 'data_inicio no horário de Brasília',
          primeiro_visto             TIMESTAMP     COMMENT 'Primeira coleta em que apareceu (UTC)',
          ultimo_visto               TIMESTAMP     COMMENT 'Última coleta em que apareceu (UTC)',
          encerrada                  BOOLEAN       COMMENT 'true quando todas as localidades voltaram',
          data_fim_estimada          TIMESTAMP     COMMENT 'Coleta em que a última localidade já não aparecia (UTC)',
          duracao_h                  DOUBLE        COMMENT 'Duração (h) do menor início informado até o fim estimado',
          duracao_observada_h        DOUBLE        COMMENT 'Duração (h) observada pelo pipeline: limite inferior',
          precisao_fim_min           DOUBLE        COMMENT 'Incerteza do fim em minutos (intervalo entre coletas)'
        """,
        """
        WITH por_ocorrencia AS (
          SELECT id_ocorrencia,
                 min(distrital)                     AS distrital,
                 array_sort(collect_set(municipio)) AS municipios,
                 array_sort(collect_set(bairro))    AS bairros,
                 count(*)                           AS localidades,
                 sum(max_consumidores)              AS consumidores_afetados,
                 min(tipo_principal)                AS tipo_principal,
                 bool_or(eh_programada)             AS eh_programada,
                 min(data_inicio)                   AS data_inicio,
                 min(primeiro_visto)                AS primeiro_visto,
                 max(ultimo_visto)                  AS ultimo_visto,
                 bool_and(encerrada)                AS encerrada,
                 max(data_fim_estimada)             AS ultimo_fim,
                 max(precisao_fim_min)              AS precisao_fim_min
          FROM {silver}.interrupcoes_historico
          GROUP BY id_ocorrencia
        )
        SELECT id_ocorrencia, distrital, municipios, bairros, localidades, consumidores_afetados,
               tipo_principal, eh_programada, data_inicio,
               from_utc_timestamp(data_inicio, 'America/Sao_Paulo')              AS data_inicio_brasilia,
               primeiro_visto, ultimo_visto, encerrada,
               CASE WHEN encerrada THEN ultimo_fim END                           AS data_fim_estimada,
               round((unix_timestamp(CASE WHEN encerrada THEN ultimo_fim ELSE ultimo_visto END)
                      - unix_timestamp(data_inicio)) / 3600.0, 2)               AS duracao_h,
               round((unix_timestamp(CASE WHEN encerrada THEN ultimo_fim ELSE ultimo_visto END)
                      - unix_timestamp(primeiro_visto)) / 3600.0, 2)            AS duracao_observada_h,
               CASE WHEN encerrada THEN precisao_fim_min END                     AS precisao_fim_min
        FROM por_ocorrencia
        """,
    ),
    "indicadores_diarios": (
        "Eventos, consumidores e duração real por dia de início (Brasília) e distrital",
        """
          dia                        DATE      COMMENT 'Dia de início da ocorrência (horário de Brasília)',
          distrital                  STRING    COMMENT 'Distrital Copel',
          eventos                    BIGINT    COMMENT 'Ocorrências iniciadas no dia',
          eventos_encerrados         BIGINT,
          eventos_em_andamento       BIGINT,
          consumidores_afetados      BIGINT,
          duracao_media_h            DOUBLE    COMMENT 'Duração média (h) das encerradas com fim conhecido em até 30 min',
          duracao_p90_h              DOUBLE    COMMENT '90% das encerradas duraram até este valor (h)',
          duracao_observada_media_h  DOUBLE    COMMENT 'Duração média observada pelo pipeline (limite inferior)',
          eventos_acima_24h          BIGINT    COMMENT 'Ocorrências com mais de 24h'
        """,
        """
        SELECT to_date(data_inicio_brasilia)                                           AS dia,
               distrital,
               count(*)                                                                AS eventos,
               count_if(encerrada)                                                     AS eventos_encerrados,
               count_if(NOT encerrada)                                                 AS eventos_em_andamento,
               sum(consumidores_afetados)                                              AS consumidores_afetados,
               round(avg(CASE WHEN encerrada AND precisao_fim_min <= 30 THEN duracao_h END), 2) AS duracao_media_h,
               round(percentile_approx(CASE WHEN encerrada AND precisao_fim_min <= 30 THEN duracao_h END, 0.9), 2)
                                                                                       AS duracao_p90_h,
               round(avg(CASE WHEN encerrada AND precisao_fim_min <= 30 THEN duracao_observada_h END), 2)
                                                                                       AS duracao_observada_media_h,
               count_if(duracao_h > 24)                                                AS eventos_acima_24h
        FROM {gold}.historico_eventos
        GROUP BY to_date(data_inicio_brasilia), distrital
        """,
    ),
}


def atualizar_tabelas(spark, cfg: Config) -> None:
    """Cria (se preciso) e atualiza as tabelas gold, na ordem de dependência."""
    nomes = {"silver": f"{cfg.catalog}.silver", "gold": f"{cfg.catalog}.gold", "duracao": DURACAO_ATE_COLETA}
    for nome, (comentario, colunas, consulta) in TABELAS.items():
        tabela = cfg.tabela("gold", nome)
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {tabela} ({colunas})
            COMMENT '{comentario}'
            TBLPROPERTIES ('{PROPRIEDADE_VERSAO}' = '{VERSAO_SCHEMA}')
        """)
        aplicar_tags(spark, tabela, "gold")
        spark.sql(f"INSERT OVERWRITE {tabela} BY NAME {consulta.format(**nomes)}")
        log.info(f"{tabela} atualizada")


def main(argv=None):
    cfg = ler_config("Camada gold COPEL", argv)
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    atualizar_tabelas(spark, cfg)

    resultados = avaliar(spark, REGRAS_GOLD, cfg.nome_completo)
    registrar(spark, cfg.tabela_qualidade, "gold", resultados)
    exigir_aprovacao(resultados)


if __name__ == "__main__":
    main()
