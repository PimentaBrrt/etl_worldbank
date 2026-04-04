# =============================================================
# ETL World Bank — Transformação
# Regras T1 a T5 conforme especificação da atividade.
# =============================================================

import logging
from typing import Optional

from src.config import INDICATORS, INCOME_GROUPS, YEAR_MIN, YEAR_MAX

logger = logging.getLogger(__name__)


# ── Utilitários ───────────────────────────────────────────────

def _safe_str(value) -> Optional[str]:
    """Aplica strip() e substitui strings vazias por None (T2)."""
    if value is None:
        return None
    s = str(value).strip()
    return s if s else None


def _safe_float(value) -> Optional[float]:
    """Conversão segura para float; retorna None em falha (T3)."""
    if value is None:
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None


def _safe_int(value) -> Optional[int]:
    """Conversão segura para int; retorna None em falha (T3)."""
    if value is None:
        return None
    try:
        return int(value)
    except (ValueError, TypeError):
        return None


# ── T1 — Filtro de entidade ───────────────────────────────────

def _is_real_country(iso2: Optional[str], income_group: Optional[str]) -> bool:
    """
    T1: País real tem iso2Code preenchido (campo distinto do "id" ISO3)
    e pertence a um grupo de renda reconhecido (LIC, MIC, HIC e subgrupos).

    Nota: o enunciado original sugeria checar len(id) == 2, mas o campo
    "id" no endpoint /v2/country é o ISO3 (3 letras, ex: "BRA"). O ISO2
    fica em "iso2Code". Agregados regionais (EAS, WLD, etc.) têm
    "iso2Code" vazio e/ou incomeLevel.id == "NA", servindo como
    critério de exclusão confiável.
    """
    if not iso2:
        return False
    if not income_group or income_group == "NA":
        return False
    return income_group in INCOME_GROUPS


# ── Transformação de países ───────────────────────────────────

def transform_countries(raw_countries: list[dict]) -> list[dict]:
    """
    Transforma os registros brutos de países aplicando T1–T3.
    Retorna lista de dicts prontos para carga na tabela countries.
    """
    transformed: list[dict] = []
    discarded = 0

    for rec in raw_countries:
        # T2 — limpeza de strings
        # No endpoint /v2/country: "id" = ISO3 (ex: "BRA"), "iso2Code" = ISO2 (ex: "BR")
        iso2         = _safe_str(rec.get("iso2Code"))
        iso3         = _safe_str(rec.get("id"))
        name         = _safe_str(rec.get("name"))
        capital      = _safe_str(rec.get("capitalCity"))
        income_raw   = _safe_str(rec.get("incomeLevel", {}).get("id") if isinstance(rec.get("incomeLevel"), dict) else None)
        region_raw   = _safe_str(rec.get("region", {}).get("value") if isinstance(rec.get("region"), dict) else None)

        # T2 — padronizar região para title-case
        region = region_raw.title() if region_raw else None

        # T1 — filtrar agregados regionais
        if not _is_real_country(iso2, income_raw):
            discarded += 1
            continue

        # T3 — conversão de tipos numéricos
        longitude = _safe_float(rec.get("longitude"))
        latitude  = _safe_float(rec.get("latitude"))

        transformed.append({
            "iso2_code":    iso2,
            "iso3_code":    iso3,
            "name":         name,
            "region":       region,
            "income_group": income_raw,
            "capital":      capital,
            "longitude":    longitude,
            "latitude":     latitude,
        })

    logger.info(
        "Países: %d aceitos, %d descartados (agregados/sem renda).",
        len(transformed), discarded,
    )
    return transformed


# ── Transformação de indicadores (dimensão) ───────────────────

def transform_indicators() -> list[dict]:
    """
    Retorna os registros estáticos dos 5 indicadores obrigatórios
    prontos para carga na tabela indicators.
    """
    return [
        {"indicator_code": code, "indicator_name": name, "unit": unit}
        for code, (name, unit) in INDICATORS.items()
    ]


# ── Transformação de fatos (wdi_facts) ───────────────────────

def transform_facts(
    raw_indicators: dict[str, list[dict]],
    valid_iso2: set[str],
) -> list[dict]:
    """
    Transforma os registros brutos de indicadores aplicando T1–T5.

    Args:
        raw_indicators: {indicator_code: [registros brutos da API]}
        valid_iso2: conjunto de ISO2 aceitos após transform_countries

    Returns:
        Lista de dicts prontos para upsert em wdi_facts.
    """
    all_facts: list[dict] = []
    total_discarded_entity  = 0
    total_discarded_temporal = 0

    for indicator_code, records in raw_indicators.items():
        for rec in records:
            # T2 — limpeza
            iso2 = _safe_str(
                rec.get("country", {}).get("id")
                if isinstance(rec.get("country"), dict)
                else None
            )

            # T1 — descartar se não for país real (já filtrado no countries,
            #      mas pode haver países sem metadados na tabela)
            if not iso2 or len(iso2) != 2 or iso2 not in valid_iso2:
                total_discarded_entity += 1
                continue

            # T3 — conversão de year
            year = _safe_int(rec.get("date"))

            # T4 — filtro temporal
            if year is None or not (YEAR_MIN <= year <= YEAR_MAX):
                total_discarded_temporal += 1
                continue

            # T3 — conversão de value (None é permitido)
            value = _safe_float(rec.get("value"))

            all_facts.append({
                "iso2_code":      iso2,
                "indicator_code": indicator_code,
                "year":           year,
                "value":          value,
            })

    logger.info(
        "Fatos brutos: %d registros válidos | "
        "%d descartados (entidade) | %d descartados (temporal).",
        len(all_facts), total_discarded_entity, total_discarded_temporal,
    )

    # T5 — Deduplicação (iso2, indicator_code, year) mantendo último
    deduped, dup_count = _deduplicate_facts(all_facts)
    logger.info("T5 — Deduplicação: %d duplicatas removidas.", dup_count)

    return deduped


def _deduplicate_facts(facts: list[dict]) -> tuple[list[dict], int]:
    """
    T5: Remove duplicatas pela chave (iso2_code, indicator_code, year).
    Como os registros vêm em ordem da API (mais recente primeiro),
    basta manter a primeira ocorrência de cada chave.
    """
    seen:   dict[tuple, dict] = {}
    for row in facts:
        key = (row["iso2_code"], row["indicator_code"], row["year"])
        if key not in seen:
            seen[key] = row

    original_count = len(facts)
    deduped        = list(seen.values())
    dup_count      = original_count - len(deduped)
    return deduped, dup_count


# ── Ponto de entrada da etapa ─────────────────────────────────

def run_transformation(
    raw_countries: list[dict],
    raw_indicators: dict[str, list[dict]],
) -> tuple[list[dict], list[dict], list[dict]]:
    """
    Orquestra todas as transformações.
    Retorna (countries, indicators, facts).
    """
    countries  = transform_countries(raw_countries)
    indicators = transform_indicators()

    valid_iso2 = {c["iso2_code"] for c in countries}
    facts      = transform_facts(raw_indicators, valid_iso2)

    return countries, indicators, facts
