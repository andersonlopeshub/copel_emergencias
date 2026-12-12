"""Governança no Unity Catalog: descrição dos schemas e tags das tabelas.

As tags permitem achar e filtrar as tabelas do projeto no Catalog Explorer
(ex.: todas as tabelas gold da fonte Copel) e documentam origem e atualização.
"""

from copel_emergencias.log import obter_logger

log = obter_logger("governanca")

DESCRICAO_SCHEMAS = {
    "bronze": "Dados brutos da API pública da Copel, como chegaram (só acréscimo)",
    "silver": "Dados limpos, tipados e deduplicados: estado atual e histórico das interrupções",
    "gold": "Visões analíticas prontas para consumo (dashboards e relatórios)",
    "monitoramento": "Resultados das verificações de qualidade de dados do pipeline",
}


def tags_da_tabela(camada: str) -> dict[str, str]:
    return {
        "projeto": "copel_emergencias",
        "camada": camada,
        "fonte": "api_publica_copel",
        "atualizacao": "15min",
    }


def aplicar_tags(spark, tabela: str, camada: str) -> None:
    pares = ", ".join(f"'{chave}' = '{valor}'" for chave, valor in tags_da_tabela(camada).items())
    spark.sql(f"ALTER TABLE {tabela} SET TAGS ({pares})")


def descrever_schemas(spark, catalog: str) -> None:
    for schema, descricao in DESCRICAO_SCHEMAS.items():
        spark.sql(f"COMMENT ON SCHEMA {catalog}.{schema} IS '{descricao}'")
