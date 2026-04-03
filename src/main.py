# =============================================================
# ETL World Bank — Orquestrador principal
# Executa as etapas Extract → Transform → Load em sequência,
# com logging estruturado e tratamento de erros.
# =============================================================

import logging
import sys
import time

from src.extract   import run_extraction
from src.transform import run_transformation
from src.load      import run_load

# ── Configuração de logging ───────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("main")


def main() -> None:
    start = time.perf_counter()
    logger.info("=== Pipeline ETL World Bank — INICIADO ===")

    # ── Extração ──────────────────────────────────────────────
    logger.info("--- ETAPA 1: EXTRAÇÃO ---")
    t0 = time.perf_counter()
    try:
        raw_countries, raw_indicators = run_extraction()
    except Exception as exc:
        logger.error("Falha crítica na extração: %s", exc, exc_info=True)
        sys.exit(1)
    logger.info("Extração concluída em %.1f s.", time.perf_counter() - t0)

    # ── Transformação ─────────────────────────────────────────
    logger.info("--- ETAPA 2: TRANSFORMAÇÃO ---")
    t0 = time.perf_counter()
    try:
        countries, indicators, facts = run_transformation(raw_countries, raw_indicators)
    except Exception as exc:
        logger.error("Falha crítica na transformação: %s", exc, exc_info=True)
        sys.exit(1)
    logger.info(
        "Transformação concluída em %.1f s. "
        "Países: %d | Indicadores: %d | Fatos: %d",
        time.perf_counter() - t0,
        len(countries), len(indicators), len(facts),
    )

    # ── Carga ─────────────────────────────────────────────────
    logger.info("--- ETAPA 3: CARGA ---")
    t0 = time.perf_counter()
    try:
        run_load(countries, indicators, facts)
    except Exception as exc:
        logger.error("Falha crítica na carga: %s", exc, exc_info=True)
        sys.exit(1)
    logger.info("Carga concluída em %.1f s.", time.perf_counter() - t0)

    elapsed = time.perf_counter() - start
    logger.info("=== Pipeline ETL finalizado em %.1f s. ===", elapsed)


if __name__ == "__main__":
    main()
