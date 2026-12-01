#!/bin/sh
set -eu
# Lab only. The random superuser credential stays on the isolated bridge.
printf '\nhost replication postgres all scram-sha-256\n' >> "$PGDATA/pg_hba.conf"
