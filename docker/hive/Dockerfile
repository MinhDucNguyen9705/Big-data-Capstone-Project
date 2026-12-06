# syntax=docker/dockerfile:1.7
# cryptopipe-hive: Hive Metastore 3.1.3 (apache/hive) with a current PostgreSQL JDBC driver. Owner: A (Platform).
# Build from the repo root:  make build-images   (or: docker build -f docker/hive/Dockerfile -t cryptopipe-hive .)
#
# Why a derived image:
#   * apache/hive:3.1.3 ships postgresql-9.4.1208 (2016). It cannot log in to Postgres 14+ (SCRAM-SHA-256 is the
#     default password method there), so it is replaced by 42.7.4 (pinned by checksum).
#   * HMS 3.1.x, not 4.x: Spark 3.5's built-in Hive client (2.3.9) talks reliably to HMS 3.1.
# The image's /entrypoint.sh runs `schematool -initSchema` on every start, which fails once the schema exists;
# deploy/hive/metastore.yaml therefore runs its own idempotent schema step and starts the metastore directly.
FROM apache/hive:3.1.3

ARG PG_JDBC_VERSION=42.7.4
USER root
RUN rm -f /opt/hive/lib/postgresql-9.4.1208.jre7.jar
ADD --chmod=644 --checksum=sha256:188976721ead8e8627eb6d8389d500dccc0c9bebd885268a3047180274a6031e \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar \
    /opt/hive/lib/postgresql-${PG_JDBC_VERSION}.jar
USER hive
LABEL org.opencontainers.image.title="cryptopipe-hive" \
      org.opencontainers.image.description="Hive Metastore 3.1.3 + PostgreSQL JDBC ${PG_JDBC_VERSION}"
