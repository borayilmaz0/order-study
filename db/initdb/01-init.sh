#!/bin/bash
# Runs ONCE, on the first boot of an empty Postgres data volume
# (docker-entrypoint-initdb.d). Creates one database per service and loads its
# schema + seed. To re-run this from scratch: `docker compose down -v && up`.
set -euo pipefail

load() {
    local db=$1 dir=$2
    echo ">> creating database $db and loading /seed/$dir ..."
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" -d postgres \
        -c "CREATE DATABASE $db;"
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" -d "$db" \
        -f "/seed/$dir/schema.sql"
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" -d "$db" \
        -f "/seed/$dir/seed.sql"
}

load order_db     order
load inventory_db inventory
load invoice_db   invoice
load dlq_db       dlq

echo ">> all service databases created and seeded."
