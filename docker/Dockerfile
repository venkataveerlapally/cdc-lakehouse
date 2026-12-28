FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
RUN pip install --no-cache-dir "psycopg[binary]" pyyaml
WORKDIR /app
COPY . /app
ENV PYTHONPATH=/app
