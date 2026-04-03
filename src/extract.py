# =============================================================
# ETL World Bank — Extração
# Responsável: consumir a API REST do Banco Mundial com
#   paginação completa e retry com backoff exponencial.
# =============================================================

import time
import logging
import requests

from src.config import (
    WB_BASE_URL, WB_FORMAT,
    WB_PER_PAGE, WB_IND_PER_PAGE,
    INDICATORS,
    RETRY_TOTAL, RETRY_BACKOFF,
)

logger = logging.getLogger(__name__)


# ── Utilitário de requisição com retry ────────────────────────

def _get_with_retry(url: str, params: dict) -> dict:
    """
    Executa GET com retry exponencial (mínimo 3 tentativas).
    Lança RuntimeError se todas as tentativas falharem.
    """
    for attempt in range(1, RETRY_TOTAL + 1):
        try:
            resp = requests.get(url, params=params, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:
            wait = RETRY_BACKOFF * (2 ** (attempt - 1))
            logger.warning(
                "Tentativa %d/%d falhou para %s — %s. "
                "Aguardando %.1f s...",
                attempt, RETRY_TOTAL, url, exc, wait,
            )
            if attempt == RETRY_TOTAL:
                raise RuntimeError(
                    f"Falha após {RETRY_TOTAL} tentativas: {url}"
                ) from exc
            time.sleep(wait)


# ── Extração de países ────────────────────────────────────────

def extract_countries() -> list[dict]:
    """
    Retorna lista bruta de países/metadados da API do Banco Mundial.
    O endpoint /v2/country retorna todos os países e agregados;
    a filtragem ocorre na etapa de transformação.
    """
    url = f"{WB_BASE_URL}/country"
    params = {"format": WB_FORMAT, "per_page": WB_PER_PAGE, "page": 1}

    all_records: list[dict] = []
    page = 1

    while True:
        params["page"] = page
        data = _get_with_retry(url, params)

        # Estrutura: [meta, [registros]]
        meta, records = data[0], data[1]
        all_records.extend(records or [])

        total_pages = int(meta.get("pages", 1))
        logger.info(
            "Países — página %d/%d | registros acumulados: %d",
            page, total_pages, len(all_records),
        )

        if page >= total_pages:
            break
        page += 1

    logger.info("Extração de países concluída: %d registros brutos.", len(all_records))
    return all_records


# ── Extração de indicadores ───────────────────────────────────

def extract_indicator(indicator_code: str) -> list[dict]:
    """
    Retorna todos os registros históricos de um indicador para
    TODOS os países (endpoint /v2/country/all/indicator/{id}).
    Implementa paginação completa.
    """
    url = f"{WB_BASE_URL}/country/all/indicator/{indicator_code}"
    params = {
        "format":   WB_FORMAT,
        "per_page": WB_IND_PER_PAGE,
        "mrv":      20,      # últimos 20 anos para cobrir desde 2010
        "page":     1,
    }

    all_records: list[dict] = []
    page = 1

    while True:
        params["page"] = page
        data = _get_with_retry(url, params)

        # A API pode retornar [meta, null] quando não há dados
        if not data or len(data) < 2 or data[1] is None:
            logger.warning(
                "Indicador %s — página %d sem dados.", indicator_code, page
            )
            break

        meta, records = data[0], data[1]
        all_records.extend(records)

        total_pages = int(meta.get("pages", 1))
        logger.info(
            "Indicador %s — página %d/%d | registros acumulados: %d",
            indicator_code, page, total_pages, len(all_records),
        )

        if page >= total_pages:
            break
        page += 1

    logger.info(
        "Indicador %s extraído: %d registros brutos em %d página(s).",
        indicator_code, len(all_records), page,
    )
    return all_records


# ── Ponto de entrada da etapa ─────────────────────────────────

def run_extraction() -> tuple[list[dict], dict[str, list[dict]]]:
    """
    Executa extração completa: países + todos os indicadores.
    Retorna (raw_countries, {indicator_code: [raw_records]}).
    """
    raw_countries = extract_countries()

    raw_indicators: dict[str, list[dict]] = {}
    for code in INDICATORS:
        raw_indicators[code] = extract_indicator(code)

    return raw_countries, raw_indicators
