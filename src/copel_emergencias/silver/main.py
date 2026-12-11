"""Camada Silver COPEL: dados limpos e tipados, gravados com MERGE idempotente.

Lê as tabelas bronze de forma incremental (só as linhas novas, via checkpoint) e
mantém:

| Tabela silver                 | Conteúdo                                         | Chave do MERGE |
| ----------------------------- | ------------------------------------------------ | -------------- |
| <catalog>.silver.interrupcoes | Estado atual: 1 linha por localidade atingida    | chave_detalhe  |
| <catalog>.silver.equipes      | Estado atual: 1 linha por equipe alocada         | cod_equipe     |
| <catalog>.silver.contingencia | Histórico: 1 linha por snapshot de contingência  | data_snapshot  |
| <catalog>.silver.populacao    | Referência: 1 linha por município                | municipio      |

Tabelas de estado atual refletem só o snapshot mais recente: o que sumiu da API
(interrupção encerrada, equipe liberada) sai da tabela.
"""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from copel_emergencias.config import Config, ler_config
from copel_emergencias.esquemas import VERSAO_SCHEMA
from copel_emergencias.governanca import aplicar_tags
from copel_emergencias.log import obter_logger
from copel_emergencias.migracoes import PROPRIEDADE_VERSAO
from copel_emergencias.qualidade import (
    REGRAS_SILVER,
    avaliar,
    criar_tabela_resultados,
    exigir_aprovacao,
    registrar,
)
from copel_emergencias.transformacoes import (
    ATRIBUTOS_HISTORICO,
    ENCERRAMENTO,
    apenas_ultimo_snapshot,
    calcular_encerramento,
    consolidar_por_chave,
    contingencia_limpa,
    equipes_limpas,
    ocorrencias_limpas,
    populacao_limpa,
    separar_quarentena,
    snapshots_do_lote,
    ultima_versao,
)

log = obter_logger("silver")

PROPRIEDADES = f"TBLPROPERTIES ('{PROPRIEDADE_VERSAO}' = '{VERSAO_SCHEMA}')"


def criar_tabelas(spark, cfg: Config) -> None:
    """Cria as tabelas silver (alvo do MERGE). IF NOT EXISTS: não recria as existentes."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {cfg.tabela("silver", "interrupcoes")} (
          chave_detalhe              STRING    COMMENT 'Chave do MERGE: md5 da localidade (ocorrência + distrital + base + município + bairro)',
          id_ocorrencia              STRING    COMMENT 'Identificador da ocorrência (não é único: 1 ocorrência gera 1 linha por bairro)',
          numero_sequencial          STRING,
          distrital                  STRING    COMMENT 'Distrital Copel (região de atendimento, ex.: DNRT = Londrina)',
          bsc                        STRING    COMMENT 'Base de serviço da Copel',
          municipio                  STRING,
          bairro                     STRING,
          latitude                   DOUBLE,
          longitude                  DOUBLE,
          tipo_principal             STRING    COMMENT 'EMERGENCIA ou INTERRUPCAO',
          tipo_interrupcao           STRING    COMMENT 'PROGRAMADA ou NAO_PROGRAMADA',
          tipo_evento                STRING,
          eh_programada              BOOLEAN,
          faixa_duracao              STRING    COMMENT 'Faixa de duração informada pela Copel (ex.: 6h_12h)',
          data_inicio                TIMESTAMP COMMENT 'Início informado pela Copel nesta coleta (UTC). Atenção: a Copel altera este campo entre coletas',
          previsao_restabelecimento  TIMESTAMP COMMENT 'Previsão de volta da energia (quando informada)',
          status_equipe              STRING    COMMENT 'Andamento do atendimento (Designada, Em deslocamento, Em execução...)',
          tem_nds                    BOOLEAN,
          qtd_consumidores           BIGINT    COMMENT 'Unidades consumidoras afetadas nesta localidade (soma dos pontos)',
          qtd_pontos                 BIGINT    COMMENT 'Pontos atingidos na localidade (a API publica 1 linha por ponto)',
          equipe_id                  STRING,
          data_snapshot              TIMESTAMP COMMENT 'Coleta da API em que a linha foi vista por último (UTC)',
          _source_file               STRING    COMMENT 'Arquivo JSON de origem no landing',
          _ingested_at               TIMESTAMP COMMENT 'Quando a silver processou a linha (UTC)'
        )
        COMMENT 'Interrupções de energia em andamento (estado atual), 1 linha por localidade atingida'
        {PROPRIEDADES}
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {cfg.tabela("silver", "equipes")} (
          cod_equipe                 STRING    COMMENT 'Código da equipe (chave do MERGE)',
          distrital                  STRING,
          bsc                        STRING,
          municipio                  STRING,
          municipios                 ARRAY<STRING> COMMENT 'Municípios atendidos',
          compartilhada              BOOLEAN,
          data_snapshot              TIMESTAMP COMMENT 'Coleta da API (UTC)',
          _source_file               STRING,
          _ingested_at               TIMESTAMP
        )
        COMMENT 'Equipes de emergência alocadas (estado atual)'
        {PROPRIEDADES}
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {cfg.tabela("silver", "contingencia")} (
          data_snapshot              TIMESTAMP COMMENT 'Coleta da API (UTC); chave do MERGE: preserva o histórico',
          atualizacao                STRING    COMMENT 'Horário de atualização informado pela Copel (texto original)',
          atualizacao_utc            TIMESTAMP COMMENT 'Horário de atualização informado pela Copel (UTC)',
          base                       STRING,
          nivel                      STRING    COMMENT 'Estágio de contingência (branco -> marrom)',
          percentual                 BIGINT    COMMENT 'Percentual dentro do estágio',
          chaves                     BIGINT,
          chi_acumulado              BIGINT,
          consumidores               BIGINT,
          emergencias                BIGINT,
          equipes                    BIGINT,
          equipes_disponiveis        BIGINT,
          distrital                  STRING,
          _source_file               STRING,
          _ingested_at               TIMESTAMP
        )
        COMMENT 'Estágio de contingência da Copel (estado todo), 1 linha por coleta'
        {PROPRIEDADES}
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {cfg.tabela("silver", "populacao")} (
          municipio                  STRING    COMMENT 'Município (chave do MERGE)',
          lat                        DOUBLE,
          lon                        DOUBLE,
          populacao                  BIGINT    COMMENT 'Habitantes',
          data_snapshot              TIMESTAMP,
          _source_file               STRING,
          _ingested_at               TIMESTAMP
        )
        COMMENT 'População e coordenadas dos municípios do Paraná (referência)'
        {PROPRIEDADES}
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {cfg.tabela("silver", "snapshots")} (
          data_snapshot              TIMESTAMP COMMENT 'Coleta da API (UTC)',
          qtd_localidades            INT       COMMENT 'Localidades com interrupção em andamento nesta coleta',
          _ingested_at               TIMESTAMP
        )
        COMMENT 'Coletas realizadas na API (base para saber quando cada interrupção sumiu)'
        {PROPRIEDADES}
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {cfg.tabela("silver", "interrupcoes_historico")} (
          chave_detalhe              STRING    COMMENT 'Localidade atingida por uma ocorrência (chave do MERGE)',
          id_ocorrencia              STRING,
          numero_sequencial          STRING,
          distrital                  STRING,
          bsc                        STRING,
          municipio                  STRING,
          bairro                     STRING,
          latitude                   DOUBLE,
          longitude                  DOUBLE,
          tipo_principal             STRING,
          tipo_interrupcao           STRING,
          tipo_evento                STRING,
          eh_programada              BOOLEAN,
          faixa_duracao              STRING    COMMENT 'Última faixa de duração publicada pela Copel',
          data_inicio                TIMESTAMP COMMENT 'Menor início já informado pela Copel (UTC); o campo muda entre coletas',
          previsao_restabelecimento  TIMESTAMP COMMENT 'Última previsão de volta da energia (UTC)',
          status_equipe              STRING    COMMENT 'Último andamento do atendimento',
          tem_nds                    BOOLEAN,
          qtd_consumidores           BIGINT    COMMENT 'Consumidores afetados na última coleta',
          qtd_pontos                 BIGINT    COMMENT 'Pontos atingidos na última coleta',
          equipe_id                  STRING,
          _source_file               STRING,
          primeiro_visto             TIMESTAMP COMMENT 'Primeira coleta em que apareceu (UTC)',
          ultimo_visto               TIMESTAMP COMMENT 'Última coleta em que apareceu (UTC)',
          max_consumidores           BIGINT    COMMENT 'Maior número de consumidores afetados já visto',
          encerrada                  BOOLEAN   COMMENT 'true: sumiu da API (energia restabelecida)',
          data_fim_estimada          TIMESTAMP COMMENT 'Primeira coleta em que já não aparecia (fim real <= este horário)',
          duracao_h                  DOUBLE    COMMENT 'Menor início informado -> fim estimado (ou última coleta, se em andamento)',
          duracao_observada_h        DOUBLE    COMMENT 'Primeira coleta -> fim estimado: limite inferior, independe do início da Copel',
          precisao_fim_min           DOUBLE    COMMENT 'Incerteza do fim, em minutos (intervalo entre coletas)',
          _ingested_at               TIMESTAMP
        )
        COMMENT 'Histórico de todas as interrupções vistas, com duração real estimada (a Copel não publica o fim)'
        {PROPRIEDADES}
    """)

    # Quarentena: mesmas colunas da silver.interrupcoes + motivo da rejeição
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {cfg.tabela("silver", "interrupcoes_quarentena")}
        COMMENT 'Linhas rejeitadas pelas regras de qualidade (não entram na silver.interrupcoes)'
        {PROPRIEDADES}
        AS SELECT *, CAST(NULL AS STRING) AS motivo FROM {cfg.tabela("silver", "interrupcoes")} WHERE false
    """)
    criar_tabela_resultados(spark, cfg.tabela_qualidade)
    for nome in ("interrupcoes", "equipes", "contingencia", "populacao", "snapshots",
                 "interrupcoes_historico", "interrupcoes_quarentena"):
        aplicar_tags(spark, cfg.tabela("silver", nome), "silver")
    aplicar_tags(spark, cfg.tabela_qualidade, "monitoramento")
    log.info("Tabelas silver prontas")


def _merge(spark, tabela: str, lote: DataFrame, chaves: list[str], apagar_faltantes: bool = False):
    """MERGE idempotente; opcionalmente remove da tabela o que não está no lote."""
    condicao = " AND ".join(f"t.{c} = s.{c}" for c in chaves)
    merge = (DeltaTable.forName(spark, tabela).alias("t")
             .merge(lote.alias("s"), condicao)
             .whenMatchedUpdateAll()
             .whenNotMatchedInsertAll())
    if apagar_faltantes:
        merge = merge.whenNotMatchedBySourceDelete()
    merge.execute()


def _snapshot_mais_novo(spark, tabela: str, lote: DataFrame) -> bool:
    """True se o lote traz um snapshot mais recente que o já gravado na tabela."""
    no_lote = lote.agg(F.max("data_snapshot")).first()[0]
    na_tabela = spark.table(tabela).agg(F.max("data_snapshot")).first()[0]
    return no_lote is not None and (na_tabela is None or no_lote >= na_tabela)


def _estado_atual(cfg: Config, nome: str, limpar, chaves: list[str], quarentena: bool = False):
    """foreachBatch de tabela de estado atual: aplica só a última foto da API."""
    tabela = cfg.tabela("silver", nome)

    def processar(lote: DataFrame, _batch_id: int) -> None:
        spark = lote.sparkSession
        ultimo = apenas_ultimo_snapshot(lote)
        if not _snapshot_mais_novo(spark, tabela, ultimo):
            log.info(f"silver.{nome}: lote sem snapshot novo, nada a fazer")
            return
        limpo = limpar(ultimo)
        if quarentena:
            limpo, rejeitadas = separar_quarentena(limpo)
            rejeitadas.write.mode("append").saveAsTable(f"{tabela}_quarentena")
        estado = ultima_versao(limpo, chaves)
        _merge(spark, tabela, estado, chaves, apagar_faltantes=True)
        log.info(f"silver.{nome}: estado atualizado para o snapshot mais recente")

    return processar


def _historico(cfg: Config, nome: str, limpar, chaves: list[str]):
    """foreachBatch de tabela histórica/referência: MERGE da versão mais recente por chave."""
    tabela = cfg.tabela("silver", nome)

    def processar(lote: DataFrame, _batch_id: int) -> None:
        _merge(lote.sparkSession, tabela, ultima_versao(limpar(lote), chaves), chaves)
        log.info(f"silver.{nome}: MERGE concluído")

    return processar


def _historico_interrupcoes(cfg: Config):
    """foreachBatch do histórico: registra as coletas, consolida cada localidade e
    marca como encerrada a que sumiu da API."""
    tab_hist = cfg.tabela("silver", "interrupcoes_historico")
    tab_snaps = cfg.tabela("silver", "snapshots")

    def processar(lote: DataFrame, _batch_id: int) -> None:
        spark = lote.sparkSession
        inicio_lote = lote.agg(F.min("data_snapshot").alias("_inicio_lote"))
        if inicio_lote.first()[0] is None:
            return

        # 1. Coletas realizadas
        _merge(spark, tab_snaps, snapshots_do_lote(lote), ["data_snapshot"])

        # 2. Localidades vistas no lote (só linhas válidas: as inválidas já vão para a quarentena)
        validas, _ = separar_quarentena(ocorrencias_limpas(lote))
        novos = consolidar_por_chave(validas)
        mais_recente = F.col("s.ultimo_visto") >= F.col("t.ultimo_visto")
        atualizar = {c: F.when(mais_recente, F.col(f"s.{c}")).otherwise(F.col(f"t.{c}"))
                     for c in ATRIBUTOS_HISTORICO}
        atualizar.update({
            "data_inicio": F.least("t.data_inicio", "s.data_inicio"),  # menor início já informado
            "primeiro_visto": F.least("t.primeiro_visto", "s.primeiro_visto"),
            "ultimo_visto": F.greatest("t.ultimo_visto", "s.ultimo_visto"),
            "max_consumidores": F.greatest("t.max_consumidores", "s.max_consumidores"),
            "_ingested_at": F.col("s._ingested_at"),
        })
        (DeltaTable.forName(spark, tab_hist).alias("t")
         .merge(novos.alias("s"), "t.chave_detalhe = s.chave_detalhe")
         .whenMatchedUpdate(set=atualizar)
         .whenNotMatchedInsertAll()
         .execute())

        # 3. Recalcula o encerramento de quem está em andamento ou foi visto neste lote
        candidatos = (spark.table(tab_hist).crossJoin(F.broadcast(inicio_lote))
                      .filter((~F.col("encerrada")) | (F.col("ultimo_visto") >= F.col("_inicio_lote")))
                      .drop("_inicio_lote"))
        encerramento = calcular_encerramento(candidatos, spark.table(tab_snaps))
        (DeltaTable.forName(spark, tab_hist).alias("t")
         .merge(encerramento.alias("s"), "t.chave_detalhe = s.chave_detalhe")
         .whenMatchedUpdate(set={c: F.col(f"s.{c}") for c in ENCERRAMENTO})
         .execute())
        log.info("silver.interrupcoes_historico: coletas consolidadas e encerramentos recalculados")

    return processar


def processar(spark, cfg: Config) -> None:
    """Um stream incremental por tabela silver, lendo as tabelas bronze."""
    streams = {
        "interrupcoes_historico": ("interrupcoes_raw", _historico_interrupcoes(cfg)),
        "interrupcoes": ("interrupcoes_raw",
                         _estado_atual(cfg, "interrupcoes", ocorrencias_limpas, ["chave_detalhe"],
                                       quarentena=True)),
        "equipes": ("interrupcoes_raw",
                    _estado_atual(cfg, "equipes", equipes_limpas, ["cod_equipe"])),
        "contingencia": ("contingencia_raw",
                         _historico(cfg, "contingencia", contingencia_limpa, ["data_snapshot"])),
        "populacao": ("populacao_raw",
                      _historico(cfg, "populacao", populacao_limpa, ["municipio"])),
    }
    consultas = []
    for nome, (origem, funcao) in streams.items():
        consultas.append((nome, spark.readStream.table(cfg.tabela("bronze", origem))
                          .writeStream
                          .foreachBatch(funcao)
                          .option("checkpointLocation", cfg.checkpoint("silver", nome, VERSAO_SCHEMA))
                          .trigger(availableNow=True)
                          .queryName(f"silver_{nome}")
                          .start()))
    for nome, consulta in consultas:
        consulta.awaitTermination()
        log.info(f"silver.{nome}: processamento incremental concluído")


def verificar(spark, cfg: Config) -> None:
    """Resumo: linhas, chaves distintas e último snapshot por tabela silver."""
    t = lambda nome: cfg.tabela("silver", nome)  # noqa: E731
    spark.sql(f"""
        SELECT 'interrupcoes' AS tabela, count(*) AS linhas, count(DISTINCT chave_detalhe) AS chaves, max(data_snapshot) AS ultimo_snapshot FROM {t("interrupcoes")}
        UNION ALL SELECT 'equipes', count(*), count(DISTINCT cod_equipe), max(data_snapshot) FROM {t("equipes")}
        UNION ALL SELECT 'contingencia', count(*), count(DISTINCT data_snapshot), max(data_snapshot) FROM {t("contingencia")}
        UNION ALL SELECT 'populacao', count(*), count(DISTINCT municipio), max(data_snapshot) FROM {t("populacao")}
    """).show(truncate=False)


def main(argv=None):
    cfg = ler_config("Camada silver COPEL", argv)
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    criar_tabelas(spark, cfg)
    processar(spark, cfg)
    verificar(spark, cfg)

    resultados = avaliar(spark, REGRAS_SILVER, cfg.nome_completo)
    registrar(spark, cfg.tabela_qualidade, "silver", resultados)
    exigir_aprovacao(resultados)  # regra de severidade 'erro' violada -> a tarefa falha


if __name__ == "__main__":
    main()
