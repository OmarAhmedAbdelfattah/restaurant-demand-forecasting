# Restaurant Demand Forecasting

Daily demand forecasts per branch and dish for a 12-branch restaurant chain in Cairo, Giza and Alexandria,
driven by the real weather, Egyptian public holidays, Ramadan and Eid. POS order exports (nested JSON) and two
public APIs go through tested ingestion and dbt into a feature table; LightGBM is backtested against a
seasonal-naive baseline and its forecasts are written back to the warehouse for Power BI.

The POS exports ship with the repo (`data/upstream.tar.xz`). They are not from any employer, but they are modelled
on the POS data I work with, including the problems it has (missing exports, re-sent files, mis-keyed prices).
Weather and holidays are real: demand in the data follows the actual daily temperatures and rain in each city and
the actual holiday calendar.

![Sales overview](docs/images/sales_overview.png)

## Background

I work in F&B analytics, and the question operations ask most is simple: how much will each branch sell
tomorrow? Prep, staffing and waste all depend on it. In Egypt the answer moves with Ramadan, Eid and the summer
heat, so I wanted a forecast that uses the real weather and holiday calendar and has to beat a simple baseline to
be worth using.

---

## Business questions

| Team | Question | Model |
|---|---|---|
| Operations | How many of each dish will each branch sell over the next 7 days? | `fct_forecast_future` |
| Operations / Finance | How much better is the model than "same day last week"? Which branches are hard to forecast? | `rpt_forecast_accuracy` |
| Marketing / Menu | How do Ramadan, Eid, public holidays and heat change what people order? | `rpt_demand_drivers` |
| Leadership | Sales by branch, channel and family, and the shift to delivery | `fct_sales_daily`, `fct_order_lines` |
| Data platform | Are the POS exports complete and fresh, and is the model still beating the baseline? | `obs_pipeline_health`, `dq_issues` |

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        POS[POS order exports<br/>daily JSON lines, nested items + modifiers]
        OM[Open-Meteo archive API<br/>daily weather · 3 cities]
        ND[Nager.Date API<br/>EG public holidays]
    end

    subgraph Ingestion [Python ingestion]
        LF[load_files.py<br/>checksum · idempotent · schema registry]
        API[apis.py<br/>retries · monthly / yearly cache]
    end

    subgraph Warehouse [Postgres · database fnb · dbt]
        RAW[raw · jsonb]
        STG[staging]
        MARTS[core · features · quality]
        FC[forecast]
        OBS[observability]
    end

    ML[forecasting/train.py<br/>LightGBM per family vs seasonal naive]

    POS --> LF --> RAW
    OM & ND --> API --> LF
    RAW --> STG --> MARTS --> ML --> FC --> OBS
    MARTS --> FC
    FC --> PBI[Power BI]
    MARTS --> PBI
    OBS --> PBI

    AF{{Airflow}} -. orchestrates .-> Ingestion
    AF -. orchestrates .-> Warehouse
    AF -. orchestrates .-> ML
```

### Airflow DAG `fnb_daily`

```
replay_upstream ─► ingest ─┬─ load_pos              (JSON lines) ─┬─► dbt_build_staging ─► dbt_build_marts ─► train_and_forecast ─► dbt_build_forecast ─► dbt_build_observability ─► health_check
                           └─ load_reference_apis   (REST APIs)  ─┘
```

`fnb_bootstrap` unpacks the POS history, fetches the APIs, loads everything through 2026-06-20, builds, trains and forecasts.

## Sources

| Source | Format | Load pattern | Notes |
|---|---|---|---|
| POS orders | Daily JSON lines; order -> items -> modifiers, branch and payment objects | Checksum-based file loads, documents kept whole in `jsonb` | Orders re-sent in the next file; one branch's export missing for 3 days; one till pricing error |
| Weather | Open-Meteo archive, one response per city and month | Cached, retried, `jsonb` | Parallel daily arrays zipped back into rows in dbt |
| Public holidays | Nager.Date, one response per year | Cached, retried, `jsonb` | Has no Ramadan and no Eid al-Fitr for 2025: kept in a seed |

## Features and model

`ml_features` holds one row per branch, dish and day, the history plus the 7 days to forecast:

* calendar: day of week, month, public holiday, Ramadan, Eid al-Fitr
* weather for the branch's city: max/min temperature, precipitation
* demand, all lagged at least 7 days: lag 7 / 14 / 28, rolling 7- and 28-day means ending 7 days back

One LightGBM model (Poisson objective) per item family, pooled over branches and dishes. The baseline is
seasonal naive (same day last week). The backtest holds out the last 8 weeks and trains only on earlier days.
Branch-days with a missing POS export are excluded from training and scoring. Accuracy is reported as WAPE
(sum of absolute errors / sum of actuals), with MAPE alongside.

## Results (history Jan 2025 to Jun 2026, backtest 29 Apr to 23 Jun 2026)

| | |
|---|---|
| Orders | 371,720 orders, 1.05M items, EGP 144.3M revenue; 53% delivery |
| Forecast accuracy | **WAPE 0.430 for LightGBM vs 0.624 for seasonal naive** (31% fewer absolute errors); MAPE 0.59 vs 0.87 |
| Every branch improves | from Heliopolis (0.393 vs 0.577) to Stanley (0.484 vs 0.699) |
| Hardest families | desserts (0.542) and grills (0.454); easiest sandwiches (0.387) and beverages (0.388) |

What drives demand (average daily units against the family's average over the buckets):

* **Ramadan:** desserts **+31%**, breakfast -78% in the daytime (it moves to suhoor), beverages -11%.
* **Eid al-Fitr:** +11% to +22% across every family.
* **Public holidays:** +13% to +23%.
* **Heat (35°C and above, 401 city-days):** beverages **+24%**, grills -14%.

Stanley (0.484), Dokki (0.480) and Miami (0.468) are the hardest branches to forecast; Heliopolis and Smouha the
easiest.

## Data quality

46 data tests (74 nodes with models and seeds), including:

| Check | Result |
|---|---|
| BR-05's POS export missing 10-12 Nov 2025 | the 3 branch-days flagged as data gaps |
| One dish rung up at 10x price | flagged (price above 3x the dish's median) |
| 1,470 orders re-sent in a later file | counted once (373,190 raw rows, 371,720 orders) |
| Daily grid complete (every branch x dish x day) | holds |
| Grid units and revenue = order lines | holds |
| `lag_7` equals units sold 7 days earlier | holds, so no target leakage |

The incremental `fct_order_lines` (836,152 rows) matches a full rebuild row for row.

## Observability

| Model | Shows |
|---|---|
| `obs_source_freshness` | Hours since each source last loaded vs the SLA seed |
| `obs_ingestion_volume` | POS orders per day vs the trailing 7-day average |
| `obs_schema_changes` | New JSON key paths after a source's first load |
| `obs_dbt_invocations`, `obs_dbt_model_timings`, `obs_dbt_test_results` | Every dbt run, model duration and test result |
| `obs_pipeline_health` | Freshness, volume, last dbt build, **model vs baseline WAPE** (error if LightGBM stops beating naive) and recent data issues |

After the bootstrap and three daily runs all 8 checks are ok.

## Dashboards

**Built for:** branch operations and supply planning. The forecast chart leads each page, with branch KPIs under it. Every page has the same header: report name, buttons to move between pages, and the date the data runs to.

Power BI report in [powerbi/Fnb.pbix](powerbi/Fnb.pbix), import mode on the `fnb` database.

| Page | What it answers |
|---|---|
| Sales Overview | Revenue, orders, delivery share, trend by family and branch |
| Forecast vs Actual | Backtest actual vs LightGBM vs naive, and the 7-day forecast |
| Drivers | Lift by Ramadan, Eid, holidays, temperature and weekday per family |
| Branch Ranking | Revenue and forecast accuracy by branch |
| Pipeline Health | Status board, freshness, volume, dbt runs, data issues |

Screenshots (exported from Power BI Desktop):

**Forecast vs actual**

![Forecast vs actual](docs/images/forecast_vs_actual.png)

**Demand drivers**

![Demand drivers](docs/images/demand_drivers.png)

**Branch ranking**

![Branch ranking](docs/images/branch_ranking.png)

**Pipeline health**

![Pipeline health](docs/images/pipeline_health.png)

## Limitations and next steps

- Twelve branches and 18 months is a small history for a dish-level model. Expect the WAPE to move as more history
  and more branches come in.
- The backtest uses observed weather. In production the model only has the weather forecast, so accuracy a few
  days out would be somewhat worse.
- Promotions, price changes and delivery-app demand are not modelled.

Next steps:

- Prediction intervals, so prep can be planned at a chosen service level instead of the point forecast.
- Weigh forecast error by its cost: waste for over-forecasting, lost sales for under-forecasting.
- Hourly forecasts per branch for staffing, and delivery orders as their own channel.

## Running it

### With Docker (recommended)

```bash
cp .env.example .env            # Windows PowerShell: copy .env.example .env
docker compose up -d --build
```

* Airflow: http://localhost:8080 (admin / admin)
* Postgres: `localhost:5432`, database `fnb` (warehouse / warehouse)

Trigger **`fnb_bootstrap`** once, then unpause **`fnb_daily`** or trigger it by hand: each run releases one more
day, retrains and forecasts the next 7 days.

### Without Docker

Requirements: Python 3.12 and Postgres 16 with a `fnb` database (credentials in `.env.example`).

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python -m pipeline bootstrap --through 2026-06-20
python -m pipeline daily                             # repeat to move forward one day
```

Other commands: `python -m forecasting.train`, `python -m pipeline reset`, `make lint`, `make test`.

## Repository layout

```
data/upstream.tar.xz  POS exports for Jan 2025 to Jun 2026
ingestion/          JSON loader with checksum, ingestion log, schema registry; Open-Meteo and Nager.Date clients
forecasting/        LightGBM per family, seasonal-naive baseline, backtest, forecasts written to the ml schema
pipeline/           CLI (unpack, bootstrap, daily, reset) and the POS release step
airflow/            Dockerfile and DAGs
dbt/
  models/staging/         pos, weather, holidays, ops
  models/intermediate/    city x day calendar
  models/marts/           core, features, quality
  models/forecast/        backtest, future forecast, accuracy
  models/observability/   pipeline health
  seeds/                  Ramadan and Eid periods, freshness SLAs
  tests/                  integrity and data-quality tests
scripts/            incremental vs full-refresh check, health printout
docs/               design decisions
powerbi/            Power BI report (.pbix)
```

## Stack

Python · LightGBM · Postgres 16 · dbt-core 1.9 · Apache Airflow 2.10 · Docker Compose · GitHub Actions · SQLFluff · Power BI
