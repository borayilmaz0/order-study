#!/usr/bin/env bash
# Reset every service database back to the seed baseline WITHOUT tearing down
# the Kafka cluster. Truncates the tables and reloads the seed SQL inside each
# service's own postgres container (the ./seed/<svc> dir is mounted there at
# /docker-entrypoint-initdb.d).
#
# Usage:  ./db/reset.sh
#
# Tip: run it while the services are idle. Afterwards the services keep their
# existing connections; no restart needed.
set -euo pipefail

reset_db() {
    local container=$1 db=$2 table=$3
    echo ">> resetting $db ($table) in $container ..."
    docker exec "$container" psql -v ON_ERROR_STOP=1 -U app -d "$db" \
        -c "TRUNCATE $table RESTART IDENTITY;"
    docker exec "$container" psql -v ON_ERROR_STOP=1 -U app -d "$db" \
        -f "/docker-entrypoint-initdb.d/seed.sql"
}

reset_db order-db     order_db     orders
reset_db inventory-db inventory_db stock
reset_db invoice-db   invoice_db   "invoices, outbox"
reset_db dlq-db       dlq_db       dead_letters

echo ">> done. all databases back to the seed baseline."
