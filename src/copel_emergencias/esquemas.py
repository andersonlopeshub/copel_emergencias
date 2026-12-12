"""Contrato de dados: schemas explícitos das fontes da API Copel.

O Auto Loader lê os JSONs com estes schemas em vez de adivinhar os tipos. Campos
novos que a Copel venha a publicar não quebram o pipeline: vão para a coluna
_rescued_data, que é monitorada pelas regras de qualidade.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

# Versão do layout das tabelas do pipeline. Tabelas sem esta versão (criadas pelos
# notebooks originais) são preservadas como backup e recriadas: ver migracoes.py
VERSAO_SCHEMA = "2"

OCORRENCIA = StructType([
    StructField("bairro", StringType()),
    StructField("bsc", StringType()),
    StructField("data_inicio", StringType()),
    StructField("distrital", StringType()),
    StructField("eh_programada", BooleanType()),
    StructField("equipe_id", StringType()),
    StructField("faixa_duracao", StringType()),
    StructField("id_ocorrencia", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("municipio", StringType()),
    StructField("numero_sequencial", StringType()),
    StructField("previsao_restabelecimento", StringType()),
    StructField("qtd_consumidores", LongType()),
    StructField("status_equipe", StringType()),
    StructField("tem_nds", BooleanType()),
    StructField("tipo_evento", StringType()),
    StructField("tipo_interrupcao", StringType()),
    StructField("tipo_principal", StringType()),
])

EQUIPE = StructType([
    StructField("bsc", StringType()),
    StructField("cod_equipe", StringType()),
    StructField("compartilhada", BooleanType()),
    StructField("distrital", StringType()),
    StructField("municipio", StringType()),
    StructField("municipios", ArrayType(StringType())),
])

MAPA_POLIGONOS = StructType([
    StructField("equipes", ArrayType(EQUIPE)),
    StructField("media_equipes_24h", LongType()),
    StructField("ocorrencias", ArrayType(OCORRENCIA)),
    StructField("pico_equipes_24h", LongType()),
])

CONTINGENCIA = StructType([
    StructField("atualizacao", StringType()),
    StructField("base", StringType()),
    StructField("chaves", LongType()),
    StructField("chi_acumulado", LongType()),
    StructField("consumidores", LongType()),
    StructField("distrital", StringType()),
    StructField("emergencias", LongType()),
    StructField("equipes", LongType()),
    StructField("equipes_disponiveis", LongType()),
    StructField("nivel", StringType()),
    StructField("percentual", LongType()),
])

POPULACAO = StructType([
    StructField("matriz", ArrayType(StructType([
        StructField("lat", DoubleType()),
        StructField("lon", DoubleType()),
        StructField("municipio", StringType()),
        StructField("populacao", LongType()),
    ]))),
    # "MUNICÍPIO - BAIRRO" -> população. Como MAP, as chaves não viram nomes de coluna
    StructField("populacao_niveis", MapType(StringType(), LongType())),
])

# Colunas de partição do landing (fonte=/ano=/mes=/dia=), descobertas pelo Auto Loader
PARTICOES = [StructField(nome, IntegerType()) for nome in ("ano", "mes", "dia")]

# Fonte da API -> (tabela bronze, schema do JSON)
FONTES_BRONZE = {
    "mapa_poligonos_data": ("interrupcoes_raw", MAPA_POLIGONOS),
    "contingencia_copel": ("contingencia_raw", CONTINGENCIA),
    "validador_populacao": ("populacao_raw", POPULACAO),
}

# Colunas de auditoria acrescentadas em toda tabela bronze
AUDITORIA_BRONZE = [
    ("_rescued_data", "STRING", "Campos fora do contrato (a API mudou): deve ficar vazio"),
    ("data_snapshot", "TIMESTAMP", "Momento da coleta na API, em UTC (do nome do arquivo)"),
    ("_source_file", "STRING", "Arquivo JSON de origem no volume landing"),
    ("_ingested_at", "TIMESTAMP", "Quando a linha entrou na bronze (UTC)"),
]


def schema_leitura(schema_json: StructType) -> StructType:
    """Schema que o Auto Loader usa para ler os arquivos: JSON + partições do caminho."""
    return StructType(schema_json.fields + PARTICOES)


def ddl_bronze(schema_json: StructType) -> str:
    """Lista de colunas da tabela bronze (DDL), derivada do contrato."""
    colunas = [f"{c.name} {c.dataType.simpleString()}" for c in schema_leitura(schema_json).fields]
    colunas += [f"{nome} {tipo} COMMENT '{comentario}'" for nome, tipo, comentario in AUDITORIA_BRONZE]
    return ",\n  ".join(colunas)


def colunas_bronze(schema_json: StructType) -> list[str]:
    """Ordem das colunas na tabela bronze (a mesma do DDL)."""
    return [c.name for c in schema_leitura(schema_json).fields] + [n for n, _, _ in AUDITORIA_BRONZE]
