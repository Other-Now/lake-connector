#!/usr/bin/env bash
# Runs the Apache Iceberg REST catalog test server (the jar inside the apache/iceberg-rest-fixture image)
# with a JDBC/SQLite catalog and a local-filesystem warehouse. No Docker needed: fetch_rest_jar.sh pulls
# the jar out of the image layer through the registry API.
#   scripts/rest_catalog.sh <warehouse dir> [port]     (foreground; Ctrl-C to stop)
set -euo pipefail
WH=${1:?warehouse dir}
PORT=${2:-8181}
JAR=${REST_JAR:-$HOME/lc-deps/rest/usr/lib/iceberg-rest/iceberg-rest-adapter.jar}
JAVA=${JAVA:-$(command -v java || echo "$HOME/jdk21/bin/java")}
mkdir -p "$WH"
export CATALOG_WAREHOUSE="$WH"
export CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog
export CATALOG_URI="jdbc:sqlite:$WH/catalog.db"
export CATALOG_JDBC_USER=user CATALOG_JDBC_PASSWORD=password
export REST_PORT=$PORT CATALOG_REST_PORT=$PORT   # the server reads the catalog property rest.port
exec "$JAVA" -Xmx512m -jar "$JAR"
