# Design decisions

Notes on the choices behind the project, and on the problems found while building it.

## Data

### Real weather and holidays
The weather and holiday calendar come from the public APIs. A hot day in Cairo in the data was a hot day in
Cairo, so the forecast's weather features carry real signal.

### Ramadan and Eid are reference data
Nager.Date has no Ramadan, and its 2025 list for Egypt has no Eid al-Fitr (Eid al-Adha is there). Both
are in the `ramadan_periods` seed with the dates observed in Egypt. Relying on the API alone would have
silently removed the strongest seasonal effect in the data.

### The business day ends at 04:00
During Ramadan a large share of orders comes after midnight (suhoor). Dated by calendar day they would
land on the next day and split one shift's demand across two dates. Orders before 04:00 belong to the
previous business day (`business_day_cutoff_hour`).

### A missing export is not zero demand
The daily grid has a row for every branch, dish and day, with zero where nothing sold, so lags line up.
But a branch-day with no orders at all is a missing POS export (BR-05, 10-12 Nov 2025). Those days are
flagged `is_data_gap`, set to null in the features, and left out of training and scoring. Learning
from them would teach the model that a branch sometimes sells nothing.

## Ingestion

### JSON whole in raw, parsed in dbt
POS documents and API responses are stored as `jsonb`. Parsing happens in staging: `jsonb_array_elements`
for items and modifiers, and the Open-Meteo parallel arrays zipped back together by position. A new field
never breaks a load; it appears in `obs_schema_changes` through the schema registry. Lists of objects are
registered once as `path[]`, so a dish with three modifiers does not register three schemas.

### API caching
Weather is fetched per city and calendar month, holidays per year. A period fully in the past is read from
the landing cache; responses are written with sorted keys, so an unchanged response keeps its checksum and is
skipped by the loader. Transient errors are retried with exponential backoff.

## Forecasting

### No feature closer than 7 days
Every demand feature is at least 7 days old (lags 7/14/28, rolling means ending 7 days back). A held-out day
is therefore predicted with what was known a week earlier, which is the horizon the forecast is used at, and a
test checks that `lag_7` really is the units sold 7 days before. Weather is the exception: the forecast days use
the archive value, i.e. perfect foresight. In production that feature would come from a weather forecast API,
and the backtest error would grow by however good that forecast is.

### One model per family
A model per dish would have 18 months of sparse counts each; one global model would have to learn that
desserts react to Ramadan and grills to heat. One LightGBM per family, pooled over branches and dishes with
branch and dish as categorical features, sits in between. Poisson objective, because the target is a count.

### WAPE first
Many branch-dish-days sell one or two units, which makes MAPE explode on small denominators (0.59 even for the
better model). WAPE weighs errors by volume and is what the health check uses: LightGBM 0.430 against 0.624 for
seasonal naive. The health check turns to error if the model ever stops beating the baseline.

### Problems found while building it
* **numpy vs pandas in the Airflow image.** Installing LightGBM upgraded numpy, and Airflow's pinned pandas then
  failed with "numpy.dtype size changed". The Dockerfile pins numpy to the version already in the image.
* **scikit-learn.** The sklearn-style `LGBMRegressor` needs scikit-learn; the native `lgb.train` API does not,
  so the image stays lean.
* **Gap days in the forecast set.** The first run produced 3,132 "future" rows instead of 3,024: gap days also
  have a null target. The future set is now the null-target rows that are not gaps.
* **Median price as a window function.** `percentile_cont` is not a window function in Postgres; `dim_items`
  aggregates it instead.
* **False freshness warning.** The POS source was flagged as days behind the newest file date, which came from the
  weather files, dated by month and already holding the forecast horizon. Only daily sources set the pace now.
