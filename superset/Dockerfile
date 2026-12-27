# Superset without Redis or a worker is enough for a demo. The official image has no Postgres driver.
FROM apache/superset:6.1.0
USER root
RUN uv pip install --python /app/.venv/bin/python psycopg2-binary==2.9.13
USER superset

# Prepares Superset's own database on the first start. Repeating it changes nothing.
CMD superset db upgrade \
    && superset fab create-admin --username "$ADMIN_USERNAME" --password "$ADMIN_PASSWORD" \
        --firstname Demo --lastname Admin --email admin@example.org \
    && superset init \
    && exec /app/docker/entrypoints/run-server.sh
