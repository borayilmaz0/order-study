#!/usr/bin/env bash
# Reset every service database back to the seed baseline WITHOUT tearing down
# the Kafka cluster. Truncates the tables and reloads the seed SQL inside the
# running postgres container (the ./seed dir is mounted at /seed there).
#
# Usage:  ./db/reset.sh
#
# Tip: run it while the services are idle. Afterwards the services keep their
# existing connections; no restart needed.
set -euo pipefail

CONTAINER=postgres

reset_db() {
    local db=$1 dir=$2 table=$3
    echo ">> resetting $db ($table) ..."
    docker exec "$CONTAINER" psql -v ON_ERROR_STOP=1 -U app -d "$db" \
        -c "TRUNCATE $table RESTART IDENTITY;"
    docker exec "$CONTAINER" psql -v ON_ERROR_STOP=1 -U app -d "$db" \
        -f "/seed/$dir/seed.sql"
}

reset_db order_db     order     orders
reset_db inventory_db inventory stock
reset_db invoice_db   invoice   invoices
reset_db dlq_db       dlq       dead_letters

echo ">> done. all databases back to the seed baseline."
