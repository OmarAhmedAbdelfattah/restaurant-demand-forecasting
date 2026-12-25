"""
Daily branch x item demand forecast: one LightGBM model per item family against a seasonal-naive baseline.

Backtest: the last 8 weeks of history are held out; models train only on earlier days. Every feature is
lagged at least 7 days, so each held-out day is predicted with information that would have existed a week
before it (the same horizon the forecast is used at). Branch-days with a known data gap are left out of
training and scoring: a missing export is not zero demand.

After the backtest each family is refit on all history and forecasts the next 7 days. Results go to the
`ml` schema; dbt computes WAPE / MAPE from them.
"""

import os
from datetime import datetime, timezone

import lightgbm as lgb
import pandas as pd
from psycopg2.extras import execute_values

from ingestion.common import warehouse_connection

FEATURES = ["branch_id", "item_id", "day_of_week", "month_of_year", "is_holiday", "is_ramadan", "is_eid_al_fitr",
            "temp_max_c", "temp_min_c", "precipitation_mm", "lag_7", "lag_14", "lag_28",
            "rolling_mean_7", "rolling_mean_28"]
CATEGORICAL = ["branch_id", "item_id"]
TEST_DAYS = 56
# native API rather than the sklearn wrapper, which would pull scikit-learn into the Airflow image
PARAMS = dict(objective="poisson", learning_rate=0.05, num_leaves=31, min_data_in_leaf=20, bagging_fraction=0.9,
              bagging_freq=1, feature_fraction=0.9, verbose=-1, seed=7)
ROUNDS = 400


def read_features(conn):
    df = pd.read_sql("select * from features.ml_features", conn, parse_dates=["sales_date"])
    for c in CATEGORICAL:
        df[c] = df[c].astype("category")
    for c in ["is_holiday", "is_ramadan", "is_eid_al_fitr"]:
        df[c] = df[c].astype(int)
    return df


def fit_predict(train, predict):
    data = lgb.Dataset(train[FEATURES], label=train["qty"], categorical_feature=CATEGORICAL)
    booster = lgb.train(PARAMS, data, num_boost_round=ROUNDS)
    return booster.predict(predict[FEATURES]).clip(min=0)


def run():
    conn = warehouse_connection()
    df = read_features(conn)
    history = df[df["qty"].notna() & ~df["is_data_gap"] & df["lag_28"].notna()]
    # gap days also have a null qty; only the horizon after the last business date is the future
    future = df[df["qty"].isna() & ~df["is_data_gap"]]
    test_start = history["sales_date"].max() - pd.Timedelta(days=TEST_DAYS - 1)
    run_id = os.getenv("PIPELINE_RUN_ID", f"manual__{datetime.now():%Y%m%dT%H%M%S}")
    trained_at = datetime.now(timezone.utc)

    backtest, forecasts = [], []
    for family, rows in history.groupby("item_family", observed=True):
        train, test = rows[rows["sales_date"] < test_start], rows[rows["sales_date"] >= test_start]
        test = test.assign(forecast_lgbm=fit_predict(train, test))
        backtest.append(test)
        upcoming = future[future["item_family"] == family]
        if len(upcoming):
            forecasts.append(upcoming.assign(forecast_lgbm=fit_predict(rows, upcoming)))

    bt = pd.concat(backtest)
    fc = pd.concat(forecasts) if forecasts else future.assign(forecast_lgbm=pd.Series(dtype=float))
    with conn.cursor() as cur:
        cur.execute("create schema if not exists ml")
        cur.execute("""create table if not exists ml.forecast_backtest (
            run_id text, trained_at timestamptz, sales_date date, branch_id text, item_id text, family text,
            actual numeric, forecast_lgbm numeric, forecast_naive numeric)""")
        cur.execute("""create table if not exists ml.forecast_future (
            run_id text, trained_at timestamptz, sales_date date, branch_id text, item_id text, family text,
            forecast_lgbm numeric, forecast_naive numeric)""")
        # only the latest run is kept; history of model quality lives in obs_dbt_* and the run id
        cur.execute("truncate ml.forecast_backtest, ml.forecast_future")
        execute_values(cur, "insert into ml.forecast_backtest values %s", [
            (run_id, trained_at, r.sales_date.date(), str(r.branch_id), str(r.item_id), r.item_family,
             float(r.qty), round(float(r.forecast_lgbm), 3), float(r.lag_7))
            for r in bt.itertuples()], page_size=5000)
        execute_values(cur, "insert into ml.forecast_future values %s", [
            (run_id, trained_at, r.sales_date.date(), str(r.branch_id), str(r.item_id), r.item_family,
             round(float(r.forecast_lgbm), 3), None if pd.isna(r.lag_7) else float(r.lag_7))
            for r in fc.itertuples()], page_size=5000)
    conn.commit()
    conn.close()

    wape = lambda a, f: (a - f).abs().sum() / a.sum()  # noqa: E731
    print(f"backtest {test_start.date()} .. {bt['sales_date'].max().date()}: {len(bt)} rows, "
          f"WAPE lgbm {wape(bt['qty'], bt['forecast_lgbm']):.3f} vs naive {wape(bt['qty'], bt['lag_7']):.3f}; "
          f"{len(fc)} future rows")


if __name__ == "__main__":
    run()
