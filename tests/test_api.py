import json
from datetime import UTC, datetime

import pytest

from copel_emergencias import api

MOMENTO = datetime(2026, 12, 11, 7, 6, 3, tzinfo=UTC)

RESPOSTAS_OK = {
    "/api/portal/mapa_poligonos_data": {"ocorrencias": [{"id_ocorrencia": "1"}], "equipes": [],
                                        "media_equipes_24h": 1, "pico_equipes_24h": 2},
    "/api/portal/contingencia_copel": {"nivel": "branco", "percentual": 87,
                                       "atualizacao": "2026-12-11 06:24:00+00:00"},
    "/api/portal/validador_populacao": {"matriz": [{"municipio": "ABATIA", "populacao": 3458}]},
}


class RespostaFalsa:
    def __init__(self, corpo, status=200):
        self.text = corpo if isinstance(corpo, str) else json.dumps(corpo)
        self.content = self.text.encode()
        self.status_code = status

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class SessaoFalsa:
    def __init__(self, respostas):
        self.respostas = respostas
        self.chamadas = []

    def get(self, url, timeout):
        rota = url.removeprefix(api.BASE_URL)
        self.chamadas.append(rota)
        return RespostaFalsa(self.respostas[rota])


def test_caminho_snapshot_particionado_em_utc():
    caminho = api.caminho_snapshot("/landing", "contingencia_copel", MOMENTO)
    assert caminho == ("/landing/fonte=contingencia_copel/ano=2026/mes=12/dia=11/"
                       "snapshot=2026-12-11T07-06-03.json")


def test_extracao_grava_todas_as_fontes(tmp_path):
    sessao = SessaoFalsa(RESPOSTAS_OK)
    gravados = api.extrair_para_landing(str(tmp_path), MOMENTO, sessao)

    assert set(gravados) == {"mapa_poligonos_data", "contingencia_copel", "validador_populacao"}
    for caminho in gravados.values():
        with open(caminho, encoding="utf-8") as arquivo:
            json.loads(arquivo.read())
    assert not list(tmp_path.rglob("*.tmp")), "não pode sobrar arquivo temporário"


def test_populacao_coletada_so_uma_vez_por_dia(tmp_path):
    api.extrair_para_landing(str(tmp_path), MOMENTO, SessaoFalsa(RESPOSTAS_OK))
    sessao = SessaoFalsa(RESPOSTAS_OK)
    gravados = api.extrair_para_landing(str(tmp_path), MOMENTO.replace(hour=8), sessao)

    assert "validador_populacao" not in gravados
    assert "/api/portal/validador_populacao" not in sessao.chamadas


def test_contrato_quebrado_nao_grava_nada(tmp_path):
    respostas = dict(RESPOSTAS_OK)
    respostas["/api/portal/contingencia_copel"] = {"nivel": "branco"}  # faltam campos

    with pytest.raises(api.ErroContratoAPI, match="percentual"):
        api.extrair_para_landing(str(tmp_path), MOMENTO, SessaoFalsa(respostas))
    assert not list(tmp_path.rglob("*.json")), "nenhuma fonte pode ser gravada se uma falhar"


@pytest.mark.parametrize("corpo, mensagem", [
    ("<html>erro</html>", "não é JSON"),
    ("[1, 2]", "esperado objeto"),
    ({"ocorrencias": "texto", "equipes": []}, "tipo str"),
])
def test_validar_contrato_rejeita_respostas_invalidas(corpo, mensagem):
    fonte = api.FONTES[0]
    texto = corpo if isinstance(corpo, str) else json.dumps(corpo)
    with pytest.raises(api.ErroContratoAPI, match=mensagem):
        api.validar_contrato(fonte, texto)


def test_sessao_tem_novas_tentativas_configuradas():
    sessao = api.criar_sessao(tentativas=3)
    retry = sessao.get_adapter("https://cdn.copel.com").max_retries
    assert retry.total == 3
    assert 503 in retry.status_forcelist
