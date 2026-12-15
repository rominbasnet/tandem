FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements-postgres.txt ./
RUN pip install --no-cache-dir -r requirements-postgres.txt \
    && groupadd --gid 10001 replica \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin replica \
    && install -d -m 0700 -o replica -g replica /data
COPY replicastore/ ./replicastore/
USER 10001:10001
ENTRYPOINT ["python", "-m", "replicastore"]
CMD ["gateway"]
