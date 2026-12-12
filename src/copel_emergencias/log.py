"""Logging padronizado: horário, nível e etapa em cada mensagem do job."""

import logging
import sys
import time

_FORMATO = "%(asctime)s UTC | %(levelname)-7s | %(name)s | %(message)s"


def obter_logger(nome: str) -> logging.Logger:
    logger = logging.getLogger(nome)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatador = logging.Formatter(_FORMATO, datefmt="%Y-%m-%d %H:%M:%S")
        formatador.converter = time.gmtime  # horário em UTC em qualquer máquina
        handler.setFormatter(formatador)
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger
