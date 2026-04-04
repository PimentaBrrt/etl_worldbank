# ETL World Bank — Painel de Indicadores Socioeconômicos

## Visão Geral

Este projeto implementa um pipeline **ETL (Extract, Transform, Load)** que consome a **API pública do Banco Mundial (World Bank Data API v2)** e persiste os dados em um banco **PostgreSQL** estruturado em modelo estrela.

O objetivo é alimentar um painel de indicadores socioeconômicos para análises comparativas entre países da América Latina, Europa e Ásia, conforme demanda de uma consultoria de desenvolvimento econômico. O pipeline é **totalmente reexecutável** (idempotente via upsert) e containerizado com Docker Compose.

---

## Modelo de Dados

### Abordagem: ORM com `DeclarativeBase` (SQLAlchemy 2.x)

**Justificativa:** O ORM com `DeclarativeBase` permite expressar a estrutura das tabelas como classes Python tipadas com `Mapped[...]`, tornando o código mais legível, com checagem de tipos em tempo de desenvolvimento. O upsert é feito via `pg_insert` (Core), combinando o melhor dos dois mundos: modelos declarativos + dialeto PostgreSQL eficiente.

### Diagrama das Tabelas

```
┌─────────────────────────────────────┐
│            countries                │
├──────────────┬──────────────────────┤
│ iso2_code PK │ CHAR(2)              │
│ iso3_code    │ CHAR(3)              │
│ name         │ VARCHAR(100) NOT NULL│
│ region       │ VARCHAR(80)          │
│ income_group │ VARCHAR(60)          │
│ capital      │ VARCHAR(80)          │
│ longitude    │ NUMERIC(9,4)         │
│ latitude     │ NUMERIC(9,4)         │
│ loaded_at    │ TIMESTAMP            │
└─────────────────────────────────────┘
         │ (FK: iso2_code)
         ▼
┌─────────────────────────────────────┐
│             wdi_facts               │
├──────────────┬──────────────────────┤
│ iso2_code PK │ CHAR(2)  FK→countries│
│ indicator_code PK│ VARCHAR(40) FK   │
│ year      PK │ SMALLINT             │
│ value        │ NUMERIC(18,4) NULL   │
│ loaded_at    │ TIMESTAMP            │
└─────────────────────────────────────┘
         ▲ (FK: indicator_code)
         │
┌─────────────────────────────────────┐
│            indicators               │
├──────────────┬──────────────────────┤
│ indicator_code PK│ VARCHAR(40)      │
│ indicator_name│ TEXT NOT NULL       │
│ unit         │ VARCHAR(30)          │
└─────────────────────────────────────┘
```

---

## Regras de Transformação (T1–T5)

| Regra | Nome | Descrição e Justificativa |
|-------|------|--------------------------|
| **T1** | Filtro de entidade | Descarta registros cujo `iso2_code` não tem exatamente 2 caracteres, ou cujo `income_group` não pertença ao conjunto `{LIC, LMC, UMC, MIC, HIC}`. Isso elimina agregados regionais (ex.: `EAS`, `WLD`) que poluem as análises comparativas. |
| **T2** | Limpeza de strings | Aplica `.strip()` em todos os campos texto e substitui strings vazias por `None`. Regiões são normalizadas para *title-case* (ex.: `"LATIN AMERICA"` → `"Latin America"`), garantindo consistência nas dimensões. |
| **T3** | Conversão de tipos | Converte `year` para `int`, `value` para `float` e coordenadas para `float`, usando `try/except` que retorna `None` em falha. Evita abortar o pipeline por um único registro malformado. |
| **T4** | Filtro temporal | Mantém apenas registros com `year` entre `2010` e o ano corrente (`datetime.now().year`). Dados anteriores a 2010 são considerados fora do escopo do painel analítico. |
| **T5** | Deduplicação | Antes da carga, remove duplicatas pela chave `(iso2_code, indicator_code, year)`, mantendo a primeira ocorrência (mais recente, pois a API retorna dados em ordem decrescente de data). Registra em log o número de duplicatas encontradas. |

---

## Como Executar

### Pré-requisitos
- Docker e Docker Compose instalados
- Acesso à internet (a API do Banco Mundial é pública e gratuita)

### Passo a passo

```bash
# 1. Clone o repositório
git clone <url-do-repositorio>
cd etl_worldbank

# 2. Crie o arquivo .env a partir do exemplo
cp .env.example .env
# Edite .env se quiser alterar usuário/senha (opcional)

# 3. Suba o ambiente e execute o pipeline
docker compose up --build

# O pipeline executa automaticamente após o Postgres estar pronto.
# Acompanhe os logs no terminal.

# 4. Para executar novamente (idempotência)
docker compose up etl

# 5. Para acessar o banco e rodar as queries de validação
docker exec -it wb_postgres psql -U etluser -d worldbank
```

---

## Consultas de Validação

Execute no psql após a primeira execução:

### 1. Volume de países carregados
```sql
SELECT COUNT(*) FROM countries;
```
**Saída esperada:** entre 200 e 220 países.

```
 count
-------
   215
(1 row)
```

### 2. Distribuição por grupo de renda
```sql
SELECT income_group, COUNT(*)
FROM countries
GROUP BY income_group
ORDER BY 2 DESC;
```
**Saída esperada:** apenas grupos LIC, LMC, UMC, HIC (sem agregados).

```
 income_group | count
--------------+-------
 HIC          |    86
 UMC          |    54
 LMC          |    50
 LIC          |    25
(4 rows)
```

### 3. Volume e taxa de nulos por indicador
```sql
SELECT
    indicator_code,
    COUNT(*) AS obs,
    SUM(CASE WHEN value IS NULL THEN 1 ELSE 0 END) AS nulls
FROM wdi_facts
GROUP BY indicator_code;
```
**Saída esperada:** cada indicador com centenas ou milhares de observações.

```
  indicator_code   | obs  | nulls
-------------------+------+-------
 SE.XPD.TOTL.GD.ZS | 2206 |     0
 NY.GDP.PCAP.KD    | 3084 |     0
 SP.POP.TOTL       | 3225 |     0
 SH.XPD.CHEX.GD.ZS | 2680 |     0
 EG.ELC.ACCS.ZS    | 2982 |     0
(5 rows)
```

### 4. PIB per capita dos 5 países de referência
```sql
SELECT c.name, f.year, f.value
FROM wdi_facts f
JOIN countries c ON c.iso2_code = f.iso2_code
WHERE f.indicator_code = 'NY.GDP.PCAP.KD'
  AND c.iso2_code IN ('BR','US','CN','DE','NG')
ORDER BY c.name, f.year;
```
**Saída esperada:** série histórica de PIB per capita do Brasil, EUA, China, Alemanha e Nigéria.

```
     name      | year |   value
---------------+------+------------
 Brazil        | 2010 |  8792.6333
...
 Brazil        | 2024 |  9566.7441
 China         | 2010 |  5764.8653
...
 China         | 2024 | 13121.6770
 Germany       | 2010 | 38526.7371
...
 Germany       | 2024 | 44027.7632
 Nigeria       | 2010 |  2315.4668
...
 Nigeria       | 2024 |  2324.6488
 United States | 2010 | 52555.7695
...
 United States | 2024 | 66356.1707
(75 rows)
```

### 5. Idempotência (reexecutar e comparar)
```sql
-- Antes: anote o count
SELECT COUNT(*) FROM wdi_facts;

-- Execute novamente: docker compose up etl

-- Depois: deve ser idêntico
SELECT COUNT(*) FROM wdi_facts;
```
**Saída esperada:** mesmo valor nas duas execuções — o upsert não duplica registros.

---

## Decisões Técnicas

**SQLAlchemy ORM vs Core:** Optei pelo ORM com `DeclarativeBase` porque as entidades do domínio (países, indicadores, fatos) mapeiam naturalmente para classes. O upsert usa o dialeto Core (`pg_insert`) direto sobre as classes ORM, evitando SQL literal e mantendo a segurança de tipos.

**Chunks no upsert de wdi_facts:** A tabela de fatos pode conter dezenas de milhares de registros. Inserir em um único statement causaria statements PostgreSQL muito grandes. O pipeline divide em chunks de 2.000 registros, equilibrando throughput e uso de memória.

**Endpoint por país em vez de `/all/`:** O endpoint `/v2/country/all/indicator/{id}` retorna dados de todos os países em um único payload, causando timeout consistente. A solução adotada foi iterar pelos ISO2 válidos e chamar `/v2/country/{iso}/indicator/{id}` individualmente. Cada request retorna ~10–20 registros e completa em menos de 1 segundo. O custo é um número maior de chamadas HTTP (~217 países × 5 indicadores = ~1.085 requests), totalmente gerenciável com o retry já existente.

**Dependência `depends_on` com `condition: service_healthy`:** O container ETL só inicia após o Postgres responder ao `pg_isready`, eliminando race conditions sem precisar de scripts `wait-for-it.sh` externos.

**Nulos permitidos em `value`:** A API do Banco Mundial reporta `null` para anos sem coleta. O modelo aceita `NULL` no campo `value` de `wdi_facts` para preservar a informação de "dado ausente" sem descartar o registro, o que seria uma perda de informação.

**`pool_pre_ping=True`:** Garante que o SQLAlchemy verifique a conexão antes de cada operação, evitando erros silenciosos em conexões ociosas que o Postgres possa ter encerrado.
