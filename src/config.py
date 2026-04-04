# =============================================================
# ETL World Bank — Configurações e parâmetros centralizados
# =============================================================

import os
from datetime import datetime

# ── Banco de dados ────────────────────────────────────────────
DB_HOST     = os.getenv("DB_HOST", "db")
DB_PORT     = os.getenv("DB_PORT", "5432")
DB_NAME     = os.getenv("DB_NAME", "worldbank")
DB_USER     = os.getenv("DB_USER", "etluser")
DB_PASSWORD = os.getenv("DB_PASSWORD", "etlpassword")

DATABASE_URL = (
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}"
    f"@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

# ── API do Banco Mundial ──────────────────────────────────────
WB_BASE_URL   = "https://api.worldbank.org/v2"
WB_FORMAT     = "json"
WB_PER_PAGE     = 300    # países por página
WB_IND_PER_PAGE = 100    # registros por página de indicador (por país — payload pequeno)
WB_MRV          = 20     # últimos N anos (cobre de 2010 ao presente)

# Grupos de renda aceitos (exclui agregados)
INCOME_GROUPS = {"LIC", "LMC", "UMC", "MIC", "HIC"}

# ── Indicadores obrigatórios ──────────────────────────────────
INDICATORS = {
    "NY.GDP.PCAP.KD": ("PIB per capita (USD constante 2015)", "USD"),
    "SP.POP.TOTL":    ("População total",                    "Pessoas"),
    "SH.XPD.CHEX.GD.ZS": ("Gasto em saúde (% do PIB)",     "% PIB"),
    "SE.XPD.TOTL.GD.ZS": ("Gasto em educação (% do PIB)",  "% PIB"),
    "EG.ELC.ACCS.ZS": ("Acesso à eletricidade (% da população)", "%"),
}

# ── Filtro temporal ────────────────────────────────────────────
YEAR_MIN = 2010
YEAR_MAX = datetime.now().year

# ── Retry / backoff ───────────────────────────────────────────
RETRY_TOTAL   = 3
RETRY_BACKOFF = 1.0   # segundos de espera base (dobra a cada tentativa)

# ── Timeout e concorrência ────────────────────────────────────
# Timeout curto por request: falha rápido e deixa o retry agir.
# 30s gerava ~104s de espera por país com falha; 10s reduz para ~33s.
REQUEST_TIMEOUT = 20   # segundos por request HTTP
# Threads simultâneos para busca de indicadores por país.
# Valor conservador para não sobrecarregar a API do Banco Mundial.
MAX_WORKERS = 16
