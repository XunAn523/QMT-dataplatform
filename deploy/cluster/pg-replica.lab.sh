#!/bin/sh
set -eu
if [ ! -s "$PGDATA/PG_VERSION" ]; then
    mkdir -p "$PGDATA"
    chown postgres:postgres "$PGDATA"
    until pg_isready -h pg -U postgres -d qmt; do sleep 1; done
    gosu postgres pg_basebackup -d 'host=pg user=postgres application_name=qmt_replica' \
        -D "$PGDATA" -X stream -R
    # Keep credentials out of service logs and the generated acceptance report.
    printf 'primary_conninfo = '\''host=pg user=postgres application_name=qmt_replica password=%s'\''\n' \
        "$PGPASSWORD" >> "$PGDATA/postgresql.auto.conf"
fi
chmod 0700 "$PGDATA"
exec gosu postgres postgres -c hot_standby=on
