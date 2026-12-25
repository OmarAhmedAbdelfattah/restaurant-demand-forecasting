FROM apache/airflow:2.10.5-python3.12

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends libpq-dev libgomp1 \
    && rm -rf /var/lib/apt/lists/*
USER airflow

# libgomp1 above is LightGBM's OpenMP runtime. numpy stays at the version airflow's pandas was built
# against; letting pip upgrade it breaks pandas with a binary incompatibility error.
RUN pip install --no-cache-dir "lightgbm~=4.5" "numpy==$(python -c 'import numpy; print(numpy.__version__)')"

# dbt lives in its own virtualenv so its dependencies never clash with airflow's
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-core~=1.9.0" "dbt-postgres~=1.9.0"
ENV PATH="${PATH}:/home/airflow/dbt-venv/bin"
