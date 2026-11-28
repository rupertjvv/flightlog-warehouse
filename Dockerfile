# Dockerfile - Builds the sample warehouse from an empty folder.
#
# Installs the requirements on a slim Python image. Running the image:
#  - make sample-data writes the eight synthetic flights
#  - make pipeline loads them, builds the marts and runs the dbt data checks
#
# Author: Rupert
#
# Changes made: [Rupert]
#  - turned off the temporary Prefect server's telemetry

FROM python:3.12-slim

# make is the one thing the slim image lacks for the Makefile targets
RUN apt-get update \
    && apt-get install -y --no-install-recommends make \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# the flow's temporary Prefect server sends usage telemetry by default, and on
# the CI runner that heartbeat logged a database lock error mid run
ENV PREFECT_SERVER_ANALYTICS_ENABLED=false

# requirements first, so a code change does not reinstall them
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["make", "sample-data", "pipeline"]
