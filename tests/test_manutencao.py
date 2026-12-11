from datetime import date

from copel_emergencias.manutencao.main import data_da_pasta, pastas_expiradas


def criar_dias(raiz, dias):
    for dia in dias:
        pasta = raiz / f"ano={dia:%Y}" / f"mes={dia:%m}" / f"dia={dia:%d}"
        pasta.mkdir(parents=True)
        (pasta / "snapshot=x.json").write_text("{}")


def test_data_da_pasta():
    assert data_da_pasta("/Volumes/c/bronze/landing/x/fonte=a/ano=2026/mes=09/dia=03") == date(2026, 9, 3)
    assert data_da_pasta("/Volumes/c/bronze/landing/x/fonte=a/ano=2026/mes=09") is None


def test_so_apaga_o_que_passou_da_retencao(tmp_path):
    criar_dias(tmp_path, [date(2026, 9, 1), date(2026, 9, 10), date(2026, 12, 11)])
    expiradas = pastas_expiradas(str(tmp_path), limite=date(2026, 9, 5), ultimo_ingerido=date(2026, 12, 11))
    assert [data_da_pasta(p) for p in expiradas] == [date(2026, 9, 1)]


def test_nunca_apaga_o_que_ainda_nao_foi_ingerido(tmp_path):
    # Bronze parada desde 31/08: mesmo fora da retenção, 01/09 ainda não está na bronze
    criar_dias(tmp_path, [date(2026, 8, 30), date(2026, 9, 1)])
    expiradas = pastas_expiradas(str(tmp_path), limite=date(2026, 12, 1), ultimo_ingerido=date(2026, 8, 31))
    assert [data_da_pasta(p) for p in expiradas] == [date(2026, 8, 30)]
