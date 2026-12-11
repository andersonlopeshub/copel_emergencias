"""Camada Bronze COPEL: extração da API, landing e tabelas bronze.

Convertido do notebook "Ingestao Copel Parana.ipynb".

Fluxo:
  1. API Copel -> /Volumes/<catalog>/bronze/landing/interrupcoes (1 JSON por snapshot)
  2. landing -> <catalog>.bronze.*_raw (read_files, 1 linha por snapshot)
  3. <catalog>.bronze.eventos (1 linha por id_ocorrencia, Paraná como um todo)
"""

import argparse
import datetime
import os

import requests
from pyspark.sql import SparkSession

BASE_URL = "https://cdn.copel.com/aneel-informacoes"

ENDPOINTS = {
    "mapa_poligonos_data": "/api/portal/mapa_poligonos_data",  # ocorrências + equipes
    "contingencia_copel": "/api/portal/contingencia_copel",  # estágio de contingência
    "validador_populacao": "/api/portal/validador_populacao",  # municípios + população
}


def preparar_catalogo(spark, catalog):
    """Garante schemas e volumes usados pelo pipeline (não recria o que já existe)."""
    for schema in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
    for volume in ("landing", "checkpoints"):
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.{volume}")


def extrair_para_landing(landing):
    """Salva 1 snapshot JSON de cada endpoint no volume landing."""
    agora = datetime.datetime.now()
    snapshot = agora.strftime("%Y-%m-%dT%H-%M-%S")
    headers = {"User-Agent": "Mozilla/5.0"}

    for nome, rota in ENDPOINTS.items():
        resp = requests.get(BASE_URL + rota, headers=headers, timeout=60)
        resp.raise_for_status()
        pasta = f"{landing}/fonte={nome}/ano={agora:%Y}/mes={agora:%m}/dia={agora:%d}"
        destino = f"{pasta}/snapshot={snapshot}.json"
        # Volumes do Unity Catalog são acessíveis como sistema de arquivos em /Volumes
        os.makedirs(pasta, exist_ok=True)
        with open(destino, "w", encoding="utf-8") as arquivo:
            arquivo.write(resp.text)
        print(f"{nome}: {resp.status_code} | {len(resp.content):,} bytes -> {destino}")


def criar_tabelas_raw(spark, catalog, landing):
    """Bronze: 1 linha por snapshot do landing (read_files lê todos os JSONs da fonte)."""
    spark.sql(f"""
        CREATE OR REPLACE TABLE {catalog}.bronze.interrupcoes_raw AS
        SELECT
          r.*,
          current_timestamp() AS _ingested_at,
          input_file_name()   AS _source_file
        FROM read_files(
          "{landing}/fonte=mapa_poligonos_data",
          format => "json"
        ) AS r
    """)

    spark.sql(f"""
        CREATE OR REPLACE TABLE {catalog}.bronze.contingencia_raw AS
        SELECT
          r.*,
          current_timestamp() AS _ingested_at,
          input_file_name()   AS _source_file
        FROM read_files(
          "{landing}/fonte=contingencia_copel",
          format => "json"
        ) AS r
    """)

    # populacao_raw: mantém apenas a matriz. O validador traz também o mapa
    # `populacao_niveis` (chaves "MUNICÍPIO - BAIRRO"), que geraria nomes de coluna
    # inválidos no Delta.
    spark.sql(f"""
        CREATE OR REPLACE TABLE {catalog}.bronze.populacao_raw AS
        SELECT
          r.matriz,
          current_timestamp() AS _ingested_at,
          input_file_name()   AS _source_file
        FROM read_files(
          "{landing}/fonte=validador_populacao",
          format => "json"
        ) AS r
    """)
    print("Tabelas bronze *_raw recriadas.")


def criar_eventos(spark, catalog):
    """Eventos (não mensal): 1 linha por id_ocorrencia, Paraná como um todo.

    - id_ocorrencia se repete por bairro atingido: a chave estável do detalhe usa
      id, sequencial, distrital, BSC, município, bairro e início.
    - Cada snapshot repete as interrupções em andamento: o detalhe é deduplicado
      antes de consolidar o evento.
    - A API não publica o fim real da interrupção (só as em andamento).
    """
    spark.sql(rf"""
        CREATE OR REPLACE TABLE {catalog}.bronze.eventos AS
        WITH detalhe AS (
          SELECT
            to_timestamp(
              regexp_extract(r._source_file, 'snapshot=([^/]+)\\.json', 1),
              "yyyy-MM-dd'T'HH-mm-ss"
            ) AS data_snapshot,
            o.id_ocorrencia, o.numero_sequencial, o.distrital, o.bsc, o.municipio, o.bairro,
            o.tipo_principal, o.tipo_interrupcao, o.tipo_evento, o.eh_programada,
            o.faixa_duracao, o.data_inicio, o.previsao_restabelecimento, o.status_equipe,
            o.qtd_consumidores
          FROM {catalog}.bronze.interrupcoes_raw r
          LATERAL VIEW explode(r.ocorrencias) t AS o
        ), dedup AS (
          SELECT *, row_number() OVER (
            PARTITION BY id_ocorrencia, numero_sequencial, distrital, bsc,
                         municipio, bairro, data_inicio
            ORDER BY data_snapshot DESC
          ) AS rn
          FROM detalhe
        )
        SELECT
          id_ocorrencia,
          max(numero_sequencial) AS numero_sequencial,
          min(to_timestamp(data_inicio)) AS data_inicio,
          max_by(to_timestamp(previsao_restabelecimento), data_snapshot) AS previsao_restabelecimento,
          max(tipo_principal) AS tipo_principal,
          max(tipo_interrupcao) AS tipo_interrupcao,
          max(tipo_evento) AS tipo_evento,
          max(eh_programada) AS eh_programada,
          max(faixa_duracao) AS faixa_duracao,
          array_sort(collect_set(status_equipe)) AS status_equipes,
          sum(qtd_consumidores) AS consumidores_afetados,
          count(*) AS localidades_atingidas,
          count(DISTINCT municipio) AS municipios_atingidos,
          array_sort(collect_set(municipio)) AS municipios,
          array_sort(collect_set(bairro)) AS bairros,
          count(DISTINCT distrital) AS distritais_atuantes,
          array_sort(collect_set(distrital)) AS distritais,
          max(data_snapshot) AS ultimo_snapshot,
          -- Duração: a API não publica o fim real (só interrupções em andamento)
          round((unix_timestamp(max(data_snapshot)) - unix_timestamp(min(to_timestamp(data_inicio)))) / 3600.0, 1) AS duracao_decorrida_h,
          round((unix_timestamp(max_by(to_timestamp(previsao_restabelecimento), data_snapshot)) - unix_timestamp(min(to_timestamp(data_inicio)))) / 3600.0, 1) AS duracao_prevista_h
        FROM dedup
        WHERE rn = 1
        GROUP BY id_ocorrencia
        ORDER BY data_inicio, id_ocorrencia
    """)
    print(f"{catalog}.bronze.eventos recriada.")


def verificar(spark, catalog):
    """Verificação: linhas por tabela bronze."""
    spark.sql(f"""
        SELECT 'interrupcoes_raw' AS tabela, count(*) AS linhas FROM {catalog}.bronze.interrupcoes_raw
        UNION ALL SELECT 'contingencia_raw', count(*) FROM {catalog}.bronze.contingencia_raw
        UNION ALL SELECT 'populacao_raw',    count(*) FROM {catalog}.bronze.populacao_raw
        UNION ALL SELECT 'eventos',          count(*) FROM {catalog}.bronze.eventos
    """).show(truncate=False)


def main():
    parser = argparse.ArgumentParser(description="Camada bronze COPEL")
    parser.add_argument("--catalog", default="copel", help="Catálogo do Unity Catalog")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    landing = f"/Volumes/{args.catalog}/bronze/landing/interrupcoes"

    preparar_catalogo(spark, args.catalog)
    extrair_para_landing(landing)
    criar_tabelas_raw(spark, args.catalog, landing)
    criar_eventos(spark, args.catalog)
    verificar(spark, args.catalog)


if __name__ == "__main__":
    main()
