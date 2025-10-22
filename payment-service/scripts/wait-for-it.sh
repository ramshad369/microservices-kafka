#!/usr/bin/env bash
# wait-for-it.sh host:port -- command args
set -e

hostport=$1
shift

until nc -z ${hostport%:*} ${hostport#*:}; do
  echo "⏳ Waiting for ${hostport}..."
  sleep 2
done

>&2 echo "✅ ${hostport} is up"
exec "$@"
