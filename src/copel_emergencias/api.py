"""Extração da API pública da Copel (painel de emergências) para o volume landing.

Boas práticas aplicadas:
- novas tentativas automáticas com espera crescente (falhas de rede e HTTP 429/5xx);
- timeout de conexão e de leitura em toda chamada;
- validação do contrato: a resposta precisa ser JSON com os campos esperados,
  senão o job falha antes de gravar dado quebrado;
- todas as fontes são baixadas e validadas antes de gravar qualquer arquivo;
- gravação atômica: escreve em arquivo temporário e renomeia, para o Auto Loader
  nunca ler um JSON pela metade.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import UTC, datetime

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from copel_emergencias.log import obter_logger

log = obter_logger("api")

BASE_URL = "https://cdn.copel.com/aneel-informacoes"
USER_AGENT = "Mozilla/5.0 (compatible; copel-emergencias-pipeline)"
TIMEOUT = (10, 60)  # (conexão, leitura) em segundos


class ErroContratoAPI(Exception):
    """A resposta da API não tem o formato esperado (o contrato mudou ou veio quebrada)."""


@dataclass(frozen=True)
class Fonte:
    nome: str
    rota: str
    campos: dict[str, type | tuple[type, ...]]  # campo obrigatório -> tipo(s) aceito(s)
    diaria: bool = False  # dado de referência: basta 1 coleta por dia


FONTES = (
    Fonte("mapa_poligonos_data", "/api/portal/mapa_poligonos_data",
          {"ocorrencias": list, "equipes": list}),
    Fonte("contingencia_copel", "/api/portal/contingencia_copel",
          {"nivel": str, "percentual": (int, float), "atualizacao": str}),
    # População por município muda raramente: 1 coleta por dia poupa a API e o armazenamento
    Fonte("validador_populacao", "/api/portal/validador_populacao",
          {"matriz": list}, diaria=True),
)


def criar_sessao(tentativas: int = 4, espera: float = 2.0) -> requests.Session:
    """Sessão HTTP com novas tentativas: esperas de 2s, 4s, 8s... entre as falhas."""
    retry = Retry(
        total=tentativas,
        connect=tentativas,
        read=tentativas,
        status=tentativas,
        backoff_factor=espera,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    sessao = requests.Session()
    sessao.mount("https://", HTTPAdapter(max_retries=retry))
    sessao.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
    return sessao


def validar_contrato(fonte: Fonte, texto: str) -> dict:
    """Confere se a resposta é JSON e tem os campos obrigatórios com o tipo certo."""
    try:
        dados = json.loads(texto)
    except json.JSONDecodeError as erro:
        raise ErroContratoAPI(f"{fonte.nome}: resposta não é JSON válido ({erro})") from erro
    if not isinstance(dados, dict):
        raise ErroContratoAPI(f"{fonte.nome}: esperado objeto JSON, veio {type(dados).__name__}")
    for campo, tipo in fonte.campos.items():
        if campo not in dados:
            raise ErroContratoAPI(f"{fonte.nome}: campo obrigatório ausente: {campo}")
        if not isinstance(dados[campo], tipo):
            raise ErroContratoAPI(
                f"{fonte.nome}: campo {campo} com tipo {type(dados[campo]).__name__}, esperado {tipo}")
    return dados


def baixar(sessao: requests.Session, fonte: Fonte) -> str:
    """Baixa uma fonte e devolve o texto JSON já validado."""
    resposta = sessao.get(BASE_URL + fonte.rota, timeout=TIMEOUT)
    resposta.raise_for_status()
    dados = validar_contrato(fonte, resposta.text)
    if fonte.nome == "mapa_poligonos_data" and not dados["ocorrencias"]:
        log.warning("mapa_poligonos_data veio sem ocorrências: conferir se o painel da Copel está no ar")
    log.info(f"{fonte.nome}: HTTP {resposta.status_code} | {len(resposta.content):,} bytes")
    return resposta.text


def caminho_snapshot(landing: str, fonte: str, momento: datetime) -> str:
    """Caminho particionado do snapshot: fonte=/ano=/mes=/dia=/snapshot=<UTC>.json"""
    return (f"{landing}/fonte={fonte}/ano={momento:%Y}/mes={momento:%m}/dia={momento:%d}/"
            f"snapshot={momento:%Y-%m-%dT%H-%M-%S}.json")


def coletada_hoje(landing: str, fonte: str, momento: datetime) -> bool:
    """True se já existe snapshot da fonte no dia (UTC) do momento informado."""
    pasta = os.path.dirname(caminho_snapshot(landing, fonte, momento))
    return os.path.isdir(pasta) and any(n.endswith(".json") for n in os.listdir(pasta))


def gravar_atomico(caminho: str, texto: str) -> None:
    """Grava em <arquivo>.tmp e renomeia: o leitor nunca vê um arquivo incompleto."""
    os.makedirs(os.path.dirname(caminho), exist_ok=True)
    temporario = caminho + ".tmp"
    with open(temporario, "w", encoding="utf-8") as arquivo:
        arquivo.write(texto)
    os.replace(temporario, caminho)


def extrair_para_landing(landing: str, momento: datetime | None = None,
                         sessao: requests.Session | None = None) -> dict[str, str]:
    """Baixa e valida todas as fontes; só então grava no landing. Devolve {fonte: caminho}."""
    momento = momento or datetime.now(UTC)
    sessao = sessao or criar_sessao()

    respostas = {}
    for fonte in FONTES:
        if fonte.diaria and coletada_hoje(landing, fonte.nome, momento):
            log.info(f"{fonte.nome}: já coletada hoje, pulando")
            continue
        respostas[fonte.nome] = baixar(sessao, fonte)

    gravados = {}
    for nome, texto in respostas.items():
        caminho = caminho_snapshot(landing, nome, momento)
        gravar_atomico(caminho, texto)
        gravados[nome] = caminho
        log.info(f"{nome}: gravado em {caminho}")
    return gravados
