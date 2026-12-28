FROM python:3.13-slim

ENV TZ=UTC
WORKDIR /airbyte/integration_code

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py ./
COPY source_appsflyer_aggregate ./source_appsflyer_aggregate

ENV AIRBYTE_ENTRYPOINT="python /airbyte/integration_code/main.py"
ENTRYPOINT ["python", "/airbyte/integration_code/main.py"]

LABEL io.airbyte.name=dataezg/source-appsflyer-aggregate-custom
LABEL io.airbyte.version=1.1.0
