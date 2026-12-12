"""Configuração central: catálogo, caminhos e nomes de tabelas.

Todo nome de tabela e caminho do pipeline sai daqui, para que trocar de catálogo
(dev/prod) seja só um parâmetro.
"""

import argparse
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    catalog: str

    @property
    def landing(self) -> str:
        """Volume com os snapshots JSON brutos da API (1 arquivo por fonte e coleta)."""
        return f"/Volumes/{self.catalog}/bronze/landing/interrupcoes"

    @property
    def checkpoints(self) -> str:
        """Checkpoints dos streams (Auto Loader e leituras incrementais)."""
        return f"/Volumes/{self.catalog}/bronze/checkpoints"

    def checkpoint(self, camada: str, nome: str, versao: str) -> str:
        """Checkpoint de um stream. A pasta muda com a versão do schema: uma migração recomeça do zero."""
        return f"{self.checkpoints}/v{versao}/{camada}/{nome}"

    @property
    def tabela_qualidade(self) -> str:
        """Histórico das verificações de qualidade de dados."""
        return f"{self.catalog}.monitoramento.qualidade"

    def tabela(self, schema: str, nome: str) -> str:
        return f"{self.catalog}.{schema}.{nome}"

    def nome_completo(self, schema_tabela: str) -> str:
        """'silver.interrupcoes' -> '<catalog>.silver.interrupcoes'."""
        return f"{self.catalog}.{schema_tabela}"


def ler_config(descricao: str, argv: list[str] | None = None) -> Config:
    """Lê os parâmetros da linha de comando (passados pelo job do bundle)."""
    parser = argparse.ArgumentParser(description=descricao)
    parser.add_argument("--catalog", required=True, help="Catálogo do Unity Catalog")
    args = parser.parse_args(argv)
    return Config(catalog=args.catalog)
