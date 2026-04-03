# =============================================================
# ETL World Bank — Carga (Load)
# Usa exclusivamente SQLAlchemy (ORM via DeclarativeBase).
# Nunca chama psycopg2 diretamente neste módulo.
# =============================================================

import logging
from datetime import datetime

from sqlalchemy import create_engine, String, Numeric, SmallInteger, Text, TIMESTAMP
from sqlalchemy import func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, Session
from sqlalchemy.dialects.postgresql import insert as pg_insert

from src.config import DATABASE_URL

logger = logging.getLogger(__name__)


# ── Modelos ORM (DeclarativeBase) ─────────────────────────────
# Escolha: ORM com DeclarativeBase.
# Justificativa: permite expressar a estrutura das tabelas como
# classes Python tipadas, facilita manutenção e é a abordagem
# recomendada pelo SQLAlchemy 2.x. O upsert usa pg_insert (Core)
# diretamente sobre os modelos, combinando os dois estilos.

class Base(DeclarativeBase):
    pass


class Country(Base):
    __tablename__ = "countries"

    iso2_code:    Mapped[str]            = mapped_column(String(2),   primary_key=True)
    iso3_code:    Mapped[str | None]     = mapped_column(String(3))
    name:         Mapped[str]            = mapped_column(String(100), nullable=False)
    region:       Mapped[str | None]     = mapped_column(String(80))
    income_group: Mapped[str | None]     = mapped_column(String(60))
    capital:      Mapped[str | None]     = mapped_column(String(80))
    longitude:    Mapped[float | None]   = mapped_column(Numeric(9, 4))
    latitude:     Mapped[float | None]   = mapped_column(Numeric(9, 4))
    loaded_at:    Mapped[datetime | None]= mapped_column(TIMESTAMP, server_default=func.now())


class Indicator(Base):
    __tablename__ = "indicators"

    indicator_code: Mapped[str] = mapped_column(String(40), primary_key=True)
    indicator_name: Mapped[str] = mapped_column(Text,       nullable=False)
    unit:           Mapped[str | None] = mapped_column(String(30))


class WdiFact(Base):
    __tablename__ = "wdi_facts"

    iso2_code:      Mapped[str]          = mapped_column(String(2),  primary_key=True)
    indicator_code: Mapped[str]          = mapped_column(String(40), primary_key=True)
    year:           Mapped[int]          = mapped_column(SmallInteger, primary_key=True)
    value:          Mapped[float | None] = mapped_column(Numeric(18, 4))
    loaded_at:      Mapped[datetime | None] = mapped_column(TIMESTAMP, server_default=func.now())


# ── Engine ────────────────────────────────────────────────────

def get_engine():
    return create_engine(DATABASE_URL, pool_pre_ping=True)


# ── Funções de upsert em lote ─────────────────────────────────

def _upsert_countries(session: Session, records: list[dict]) -> None:
    """
    Upsert em lote na tabela countries.
    Atualiza todos os campos exceto a PK em caso de conflito.
    """
    if not records:
        logger.warning("Nenhum registro de países para carregar.")
        return

    stmt = pg_insert(Country).values(records)
    stmt = stmt.on_conflict_do_update(
        index_elements=["iso2_code"],
        set_={
            "iso3_code":    stmt.excluded.iso3_code,
            "name":         stmt.excluded.name,
            "region":       stmt.excluded.region,
            "income_group": stmt.excluded.income_group,
            "capital":      stmt.excluded.capital,
            "longitude":    stmt.excluded.longitude,
            "latitude":     stmt.excluded.latitude,
            "loaded_at":    func.now(),
        },
    )
    session.execute(stmt)
    logger.info("Países: %d registros inseridos/atualizados.", len(records))


def _upsert_indicators(session: Session, records: list[dict]) -> None:
    """Upsert em lote na tabela indicators."""
    if not records:
        return

    stmt = pg_insert(Indicator).values(records)
    stmt = stmt.on_conflict_do_update(
        index_elements=["indicator_code"],
        set_={
            "indicator_name": stmt.excluded.indicator_name,
            "unit":           stmt.excluded.unit,
        },
    )
    session.execute(stmt)
    logger.info("Indicadores: %d registros inseridos/atualizados.", len(records))


def _upsert_facts(session: Session, records: list[dict]) -> None:
    """
    Upsert em lote na tabela wdi_facts.
    A PK composta (iso2_code, indicator_code, year) garante idempotência.
    Insere em chunks para evitar statements muito grandes.
    """
    if not records:
        logger.warning("Nenhum fato para carregar.")
        return

    CHUNK_SIZE = 2000
    total = 0
    for i in range(0, len(records), CHUNK_SIZE):
        chunk = records[i : i + CHUNK_SIZE]
        stmt = pg_insert(WdiFact).values(chunk)
        stmt = stmt.on_conflict_do_update(
            index_elements=["iso2_code", "indicator_code", "year"],
            set_={
                "value":     stmt.excluded.value,
                "loaded_at": func.now(),
            },
        )
        session.execute(stmt)
        total += len(chunk)
        logger.debug("wdi_facts: %d/%d registros processados.", total, len(records))

    logger.info("wdi_facts: %d registros inseridos/atualizados.", len(records))


# ── Ponto de entrada da etapa ─────────────────────────────────

def run_load(
    countries:  list[dict],
    indicators: list[dict],
    facts:      list[dict],
) -> None:
    """
    Orquestra a carga respeitando a ordem de integridade referencial:
        1. countries  (dimensão)
        2. indicators (dimensão)
        3. wdi_facts  (fatos — depende das duas acima)

    Cada tabela é carregada em transação própria com rollback automático.
    """
    engine = get_engine()

    # 1. Countries
    with Session(engine) as session:
        with session.begin():
            _upsert_countries(session, countries)

    # 2. Indicators
    with Session(engine) as session:
        with session.begin():
            _upsert_indicators(session, indicators)

    # 3. wdi_facts
    with Session(engine) as session:
        with session.begin():
            _upsert_facts(session, facts)

    logger.info("Carga concluída com sucesso.")
