import pytest

from copel_emergencias.config import Config, ler_config


def test_caminhos_derivados_do_catalogo():
    cfg = Config(catalog="copel_dev")
    assert cfg.landing == "/Volumes/copel_dev/bronze/landing/interrupcoes"
    assert cfg.checkpoints == "/Volumes/copel_dev/bronze/checkpoints"
    assert cfg.checkpoint("silver", "equipes", "2") == "/Volumes/copel_dev/bronze/checkpoints/v2/silver/equipes"
    assert cfg.tabela("silver", "interrupcoes") == "copel_dev.silver.interrupcoes"


def test_ler_config_exige_catalogo():
    assert ler_config("teste", ["--catalog", "copel"]).catalog == "copel"
    with pytest.raises(SystemExit):
        ler_config("teste", [])
