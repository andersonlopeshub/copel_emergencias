"""Regras de qualidade de dados (data quality) do pipeline.

Cada regra conta quantas linhas a violam. Severidade:
- erro:   o dado não é confiável -> registra e FALHA a tarefa (o job envia alerta);
- alerta: algo fora do normal    -> só registra, para acompanhamento.

Uma regra pode tolerar um percentual de violações (limite_percentual). Todo
resultado é gravado em <catalog>.monitoramento.qualidade, que alimenta o
dashboard e os alertas SQL.

As consultas usam marcadores {schema.tabela}, trocados pelo nome completo no catálogo.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass

from copel_emergencias.log import obter_logger

log = obter_logger("qualidade")

DURACAO_H = "(unix_timestamp(data_snapshot) - unix_timestamp(data_inicio)) / 3600.0"
TOLERANCIA_H = 0.5  # folga entre o cálculo da faixa pela Copel e o momento da coleta

# Faixas de duração publicadas pela Copel: (mínimo, máximo) em horas
FAIXAS = {"ate_1h": (0, 1), "1h_3h": (1, 3), "3h_6h": (3, 6), "6h_12h": (6, 12),
          "12h_24h": (12, 24), "24h_48h": (24, 48), "mais_48h": (48, None)}


def _faixa_incoerente() -> str:
    casos = []
    for faixa, (minimo, maximo) in FAIXAS.items():
        condicoes = [f"{DURACAO_H} < {minimo - TOLERANCIA_H}"]
        if maximo is not None:
            condicoes.append(f"{DURACAO_H} > {maximo + TOLERANCIA_H}")
        casos.append(f"WHEN '{faixa}' THEN ({' OR '.join(condicoes)})")
    return f"(CASE faixa_duracao {' '.join(casos)} ELSE false END)"


@dataclass(frozen=True)
class Regra:
    nome: str
    descricao: str
    tabela: str                       # schema.tabela avaliada
    violacao: str | None = None       # predicado SQL: linha que viola a regra
    filtro: str = "true"              # quais linhas avaliar
    consulta: str | None = None       # alternativa: SQL que devolve (total, violadas)
    severidade: str = "erro"          # erro | alerta
    limite_percentual: float = 0.0    # % de violações tolerado

    def sql(self) -> str:
        if self.consulta:
            return self.consulta
        return (f"SELECT count(*) AS total, "
                f"coalesce(sum(CASE WHEN {self.violacao} THEN 1 ELSE 0 END), 0) AS violadas "
                f"FROM {{{self.tabela}}} WHERE {self.filtro}")


@dataclass(frozen=True)
class Resultado:
    regra: Regra
    total: int
    violadas: int

    @property
    def percentual(self) -> float:
        return round(100.0 * self.violadas / self.total, 2) if self.total else 0.0

    @property
    def aprovada(self) -> bool:
        return self.percentual <= self.regra.limite_percentual


ULTIMO_SNAPSHOT = "data_snapshot = (SELECT max(data_snapshot) FROM {%s})"

REGRAS_SILVER = [
    Regra("chave_detalhe_unica", "Cada localidade atingida aparece uma única vez no estado atual",
          "silver.interrupcoes",
          consulta="SELECT count(*) AS total, count(*) - count(DISTINCT chave_detalhe) AS violadas "
                   "FROM {silver.interrupcoes}"),
    Regra("consumidores_nao_negativos", "qtd_consumidores não pode ser negativo",
          "silver.interrupcoes", "qtd_consumidores < 0"),
    Regra("inicio_nao_no_futuro",
          "Início da interrupção não pode ser depois da coleta (indica fuso horário errado)",
          "silver.interrupcoes", "data_inicio > data_snapshot + INTERVAL 15 MINUTES"),
    Regra("faixa_duracao_coerente",
          "Duração calculada bate com a faixa publicada pela Copel (valida o fuso UTC-6)",
          "silver.interrupcoes", _faixa_incoerente(), limite_percentual=5.0),
    Regra("coordenadas_no_parana", "Latitude/longitude dentro do Paraná",
          "silver.interrupcoes",
          "NOT (latitude BETWEEN -26.8 AND -22.4 AND longitude BETWEEN -54.7 AND -47.9)",
          severidade="alerta", limite_percentual=1.0),
    Regra("municipios_com_populacao", "Todo município com interrupção existe na base de população",
          "silver.interrupcoes",
          consulta="SELECT count(DISTINCT i.municipio) AS total, "
                   "count(DISTINCT CASE WHEN p.municipio IS NULL THEN i.municipio END) AS violadas "
                   "FROM {silver.interrupcoes} i LEFT JOIN {silver.populacao} p ON p.municipio = i.municipio",
          severidade="alerta"),
    Regra("api_sem_campos_novos",
          "O último snapshot não trouxe campos fora do contrato (_rescued_data vazio)",
          "bronze.interrupcoes_raw", "_rescued_data IS NOT NULL",
          filtro=ULTIMO_SNAPSHOT % "bronze.interrupcoes_raw", severidade="alerta"),
    Regra("contingencia_sem_campos_novos",
          "O último snapshot de contingência não trouxe campos fora do contrato",
          "bronze.contingencia_raw", "_rescued_data IS NOT NULL",
          filtro=ULTIMO_SNAPSHOT % "bronze.contingencia_raw", severidade="alerta"),
    Regra("snapshot_com_ocorrencias", "O último snapshot da API trouxe ocorrências",
          "bronze.interrupcoes_raw", "size(ocorrencias) = 0",
          filtro=ULTIMO_SNAPSHOT % "bronze.interrupcoes_raw", severidade="alerta"),
    Regra("api_sem_pontos_repetidos",
          "O último snapshot não repetiu pontos (falha da API, tratada na silver: só monitora)",
          "bronze.interrupcoes_raw",
          consulta="SELECT count(*) AS total, count(*) - count(DISTINCT concat_ws('|', o.id_ocorrencia, "
                   "o.numero_sequencial, o.distrital, o.bsc, o.municipio, o.bairro, o.latitude, o.longitude, "
                   "o.qtd_consumidores, o.status_equipe, o.equipe_id)) AS violadas "
                   "FROM {bronze.interrupcoes_raw} LATERAL VIEW explode(ocorrencias) t AS o "
                   "WHERE data_snapshot = (SELECT max(data_snapshot) FROM {bronze.interrupcoes_raw})",
          severidade="alerta"),
    Regra("historico_chave_unica", "Cada localidade aparece uma única vez no histórico",
          "silver.interrupcoes_historico",
          consulta="SELECT count(*) AS total, count(*) - count(DISTINCT chave_detalhe) AS violadas "
                   "FROM {silver.interrupcoes_historico}"),
    Regra("historico_fim_depois_do_inicio", "Interrupção encerrada termina depois de começar",
          "silver.interrupcoes_historico", "data_fim_estimada < data_inicio",
          filtro="encerrada"),
    Regra("historico_em_andamento_igual_estado_atual",
          "Localidades em andamento no histórico = estado atual da silver",
          "silver.interrupcoes_historico",
          consulta="SELECT 1 AS total, CASE WHEN "
                   "(SELECT count(*) FROM {silver.interrupcoes_historico} WHERE NOT encerrada) = "
                   "(SELECT count(*) FROM {silver.interrupcoes}) THEN 0 ELSE 1 END AS violadas",
          severidade="alerta"),
    Regra("quarentena_vazia", "Nenhuma linha do último snapshot foi para a quarentena",
          "silver.interrupcoes_quarentena",
          consulta="SELECT (SELECT count(*) FROM {silver.interrupcoes}) AS total, count(*) AS violadas "
                   "FROM {silver.interrupcoes_quarentena} "
                   "WHERE data_snapshot = (SELECT max(data_snapshot) FROM {silver.interrupcoes})",
          severidade="alerta"),
]

REGRAS_GOLD = [
    Regra("gold_eventos_fecha_com_silver",
          "Total de consumidores da gold.eventos = silver.interrupcoes",
          "gold.eventos",
          consulta="SELECT 1 AS total, CASE WHEN "
                   "(SELECT coalesce(sum(qtd_consumidores), 0) FROM {gold.eventos}) = "
                   "(SELECT coalesce(sum(qtd_consumidores), 0) FROM {silver.interrupcoes}) "
                   "THEN 0 ELSE 1 END AS violadas"),
    Regra("gold_historico_um_por_ocorrencia",
          "gold.historico_eventos tem 1 linha por id_ocorrencia do histórico da silver",
          "gold.historico_eventos",
          consulta="SELECT 1 AS total, CASE WHEN "
                   "(SELECT count(*) FROM {gold.historico_eventos}) = "
                   "(SELECT count(DISTINCT id_ocorrencia) FROM {silver.interrupcoes_historico}) "
                   "THEN 0 ELSE 1 END AS violadas"),
    Regra("gold_eventos_um_por_ocorrencia", "gold.eventos tem 1 linha por id_ocorrencia da silver",
          "gold.eventos",
          consulta="SELECT 1 AS total, CASE WHEN "
                   "(SELECT count(*) FROM {gold.eventos}) = "
                   "(SELECT count(DISTINCT id_ocorrencia) FROM {silver.interrupcoes}) "
                   "THEN 0 ELSE 1 END AS violadas"),
]


def resolver_sql(sql: str, nome_tabela: Callable[[str], str]) -> str:
    """Troca {schema.tabela} pelo nome completo da tabela."""
    return re.sub(r"\{([a-z_]+)\.([a-z_]+)\}", lambda m: nome_tabela(f"{m.group(1)}.{m.group(2)}"), sql)


def avaliar(spark, regras: list[Regra], nome_tabela: Callable[[str], str]) -> list[Resultado]:
    resultados = []
    for regra in regras:
        linha = spark.sql(resolver_sql(regra.sql(), nome_tabela)).first()
        resultado = Resultado(regra, int(linha["total"] or 0), int(linha["violadas"] or 0))
        nivel = log.info if resultado.aprovada else (log.error if regra.severidade == "erro" else log.warning)
        nivel(f"[{'OK' if resultado.aprovada else regra.severidade.upper()}] {regra.nome}: "
              f"{resultado.violadas}/{resultado.total} violações ({resultado.percentual}%)")
        resultados.append(resultado)
    return resultados


class ErroQualidade(Exception):
    """Uma ou mais regras de severidade 'erro' foram violadas."""


def exigir_aprovacao(resultados: list[Resultado]) -> None:
    reprovadas = [r.regra.nome for r in resultados if not r.aprovada and r.regra.severidade == "erro"]
    if reprovadas:
        raise ErroQualidade(f"Regras de qualidade reprovadas: {', '.join(reprovadas)}")


def criar_tabela_resultados(spark, tabela_resultados: str) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {tabela_resultados} (
          camada             STRING    COMMENT 'silver ou gold',
          tabela             STRING    COMMENT 'Tabela avaliada (schema.tabela)',
          regra              STRING,
          descricao          STRING,
          severidade         STRING    COMMENT 'erro (falha o job) ou alerta (só registra)',
          linhas_avaliadas   BIGINT,
          linhas_violadas    BIGINT,
          percentual_violado DOUBLE,
          limite_percentual  DOUBLE    COMMENT 'Percentual de violações tolerado',
          aprovada           BOOLEAN,
          executado_em       TIMESTAMP COMMENT 'Momento da verificação (UTC)'
        )
        COMMENT 'Histórico das verificações de qualidade de dados do pipeline'
    """)


def registrar(spark, tabela_resultados: str, camada: str, resultados: list[Resultado]) -> None:
    """Acrescenta os resultados em monitoramento.qualidade (histórico das verificações)."""
    linhas = [(camada, r.regra.tabela, r.regra.nome, r.regra.descricao, r.regra.severidade,
               r.total, r.violadas, float(r.percentual), float(r.regra.limite_percentual), r.aprovada)
              for r in resultados]
    colunas = ("camada string, tabela string, regra string, descricao string, severidade string, "
               "linhas_avaliadas bigint, linhas_violadas bigint, percentual_violado double, "
               "limite_percentual double, aprovada boolean")
    from pyspark.sql import functions as F  # import local: o módulo é testável sem Spark

    (spark.createDataFrame(linhas, colunas)
     .withColumn("executado_em", F.current_timestamp())
     .write.mode("append").saveAsTable(tabela_resultados))
