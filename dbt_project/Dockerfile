FROM python:3.10-slim

WORKDIR /usr/app/dbt

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Setting dbt profiles dir to current working dir so it picks up profiles.yml
ENV DBT_PROFILES_DIR=/usr/app/dbt

CMD ["dbt", "run"]
