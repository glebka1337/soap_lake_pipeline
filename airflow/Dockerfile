FROM apache/airflow:2.8.4-python3.10

USER root
# Install necessary build packages if needed for compiling Python libraries
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
    build-essential git \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow
# Install dbt-clickhouse and dbt-core inline with Airflow
RUN pip install --no-cache-dir \
    dbt-core==1.7.9 \
    dbt-clickhouse==1.7.3 \
    'protobuf<5' \
    astronomer-cosmos \
    flask-session==0.5.0 \
    && SESSIONS_PY=$(python -c "import flask_session.sessions; print(flask_session.sessions.__file__)") \
    && sed -i 's/saved_session.expiry <= datetime.utcnow()/saved_session.expiry.replace(tzinfo=None) <= datetime.utcnow()/' "$SESSIONS_PY" \
    && echo "Patched flask-session datetime bug in $SESSIONS_PY"