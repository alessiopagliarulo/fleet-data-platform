#!/bin/bash
# Runs sql/ddl/*.sql in filename order as sa. The scripts are idempotent, so reruns are safe.
set -euo pipefail
for f in /sql/ddl/*.sql; do
  echo "db-init: $f"
  /opt/mssql-tools18/bin/sqlcmd -C -b -I -S "$MSSQL_HOST,$MSSQL_PORT" -U sa -P "$MSSQL_SA_PASSWORD" \
    -v ETL_PASSWORD="$MSSQL_ETL_PASSWORD" READER_PASSWORD="$MSSQL_READER_PASSWORD" -i "$f"
done
echo "db-init: done"
