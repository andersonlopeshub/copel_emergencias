"""Logging padronizado: horário, nível e etapa em cada mensagem do job."""

import logging
import sys

_FORMATO = "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s"


def obter_logger(nome: str) -> logging.Logger:
    logger = logging.getLogger(nome)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter(_FORMATO, datefmt="%Y-%m-%d %H:%M:%S"))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger
