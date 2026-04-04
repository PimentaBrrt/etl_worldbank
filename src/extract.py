# =============================================================
# ETL World Bank — Extração
# Responsável: consumir a API REST do Banco Mundial com
#   paginação completa e retry com backoff exponencial.
#
# Estratégia de indicadores: /v2/country/{iso}/indicator/{id}
#   O endpoint /v2/country/all/indicator/{id} causa timeout por
#   retornar todos os países em um payload único muito pesado.
#   Iteramos por ISO2 individualmente com ThreadPoolExecutor
#   para paralelizar os requests e reduzir o tempo total.
# =============================================================

import time
import logging
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed

from src.config import (
    WB_BASE_URL, WB_FORMAT,
    WB_PER_PAGE, WB_IND_PER_PAGE, WB_MRV,
    INDICATORS,
    RETRY_TOTAL, RETRY_BACKOFF,
    REQUEST_TIMEOUT, MAX_WORKERS,
)

logger = logging.getLogger(__name__)


# ── Utilitário de requisição com retry ────────────────────────

def _get_with_retry(url: str, params: dict) -> list:
    """
    Executa GET com retry exponencial (mínimo 3 tentativas).
    Usa REQUEST_TIMEOUT curto para falhar rápido em vez de
    bloquear a thread por 30s antes de tentar novamente.
    Lança RuntimeError se todas as tentativas falharem.
    """
    for attempt in range(1, RETRY_TOTAL + 1):
        try:
            resp = requests.get(url, params=params, timeout=REQUEST_TIMEOUT)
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


# ── Extração de indicador por país (uma thread) ───────────────

def _extract_indicator_for_country(iso2: str, indicator_code: str) -> list[dict]:
    """
    Busca a série histórica de UM indicador para UM país.
    Endpoint: /v2/country/{iso2}/indicator/{id}
    Chamada segura para uso em threads paralelas — sem estado compartilhado.
    Retorna lista vazia se a API não tiver dados para o par.
    """
    url = f"{WB_BASE_URL}/country/{iso2}/indicator/{indicator_code}"
    params = {
        "format":   WB_FORMAT,
        "per_page": WB_IND_PER_PAGE,
        "mrv":      WB_MRV,
        "page":     1,
    }

    all_records: list[dict] = []
    page = 1

    while True:
        params["page"] = page
        try:
            data = _get_with_retry(url, params)
        except RuntimeError as exc:
            logger.warning("Ignorando %s/%s após falhas: %s", iso2, indicator_code, exc)
            break

        if not data or len(data) < 2 or data[1] is None:
            break

        meta, records = data[0], data[1]
        all_records.extend(records)

        total_pages = int(meta.get("pages", 1))
        if page >= total_pages:
            break
        page += 1

    return all_records


# ── Extração paralela por indicador ──────────────────────────

def extract_indicator(indicator_code: str, iso2_list: list[str]) -> list[dict]:
    """
    Coleta a série histórica de um indicador para todos os países
    em iso2_list usando MAX_WORKERS threads simultâneas.

    Por que threads e não processos?
      - O gargalo é I/O (espera de rede), não CPU.
      - Threads compartilham memória sem overhead de serialização.
      - O GIL do Python não prejudica código bloqueado em I/O.

    Thread-safety: cada thread opera em seu próprio escopo local;
    os resultados são acumulados via as_completed() na thread principal.
    """
    total_countries = len(iso2_list)
    all_records: list[dict] = []
    completed = 0

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        # Submete todas as tarefas de uma vez; o executor gerencia a fila
        futures = {
            executor.submit(_extract_indicator_for_country, iso2, indicator_code): iso2
            for iso2 in iso2_list
        }

        for future in as_completed(futures):
            iso2 = futures[future]
            completed += 1
            try:
                records = future.result()
                all_records.extend(records)
            except Exception as exc:
                # Falha isolada: não aborta os demais países
                logger.error("Erro inesperado em %s/%s: %s", iso2, indicator_code, exc)

            # Log de progresso a cada 20 países
            if completed % 20 == 0 or completed == total_countries:
                logger.info(
                    "Indicador %s — %d/%d países concluídos | "
                    "registros acumulados: %d",
                    indicator_code, completed, total_countries, len(all_records),
                )

    logger.info(
        "Indicador %s extraído: %d registros para %d países.",
        indicator_code, len(all_records), total_countries,
    )
    return all_records


# ── Utilitário: filtrar ISO2 válidos da resposta bruta ────────

def _filter_valid_iso2(raw_countries: list[dict]) -> list[str]:
    """
    Extrai os ISO2 de países reais a partir da lista bruta.
    Replica o critério T1 (incomeLevel presente e não-agregado)
    para evitar dependência circular com transform.py.

    Nota: no endpoint /v2/country o campo "id" é o ISO3 (ex: "BRA").
    O ISO2 fica em "iso2Code" (ex: "BR"). Agregados regionais têm
    "iso2Code" vazio ou ausente, o que serve como critério de exclusão.
    """
    valid = []
    for rec in raw_countries:
        iso2      = (rec.get("iso2Code") or "").strip()
        income    = rec.get("incomeLevel", {})
        income_id = (income.get("id") or "").strip() if isinstance(income, dict) else ""
        if iso2 and income_id and income_id != "NA":
            valid.append(iso2)
    return valid


# ── Ponto de entrada da etapa ─────────────────────────────────

def run_extraction() -> tuple[list[dict], dict[str, list[dict]]]:
    """
    Executa extração completa: países + todos os indicadores.

    Fluxo:
        1. Extrai metadados de países (endpoint /v2/country)
        2. Filtra os ISO2 válidos da resposta bruta
        3. Para cada indicador, dispara MAX_WORKERS threads paralelas
           usando /v2/country/{iso}/indicator/{id} por país

    Retorna (raw_countries, {indicator_code: [raw_records]}).
    """
    raw_countries = extract_countries()

    iso2_list = _filter_valid_iso2(raw_countries)
    logger.info(
        "%d ISO2 válidos identificados para consulta de indicadores.",
        len(iso2_list),
    )

    raw_indicators: dict[str, list[dict]] = {}
    for code in INDICATORS:
        raw_indicators[code] = extract_indicator(code, iso2_list)

    return raw_countries, raw_indicators
