# Postgres with the chat schema baked in.
# Scripts in /docker-entrypoint-initdb.d run only on first start with an empty data directory.
FROM postgres:18-alpine
COPY 01-schema.sql /docker-entrypoint-initdb.d/
