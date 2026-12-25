"""Runtime settings, read from `CRYPTO_*` environment variables (and `.env` for local runs).

Every field has a local default so tests and `crypto demo local` run with no `.env` and no cluster.
On Kubernetes the values come from the pod environment (see `deploy/`).
"""

from __future__ import annotations

from typing import Literal

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="CRYPTO_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Kafka (B, C)
    kafka_bootstrap: str = "localhost:9092"
    kafka_security_protocol: str = "PLAINTEXT"  # SASL_SSL once A5 (security) is deployed
    # A5: SCRAM credentials come from Secrets (secretKeyRef), never from the shared ConfigMap. Empty = no auth.
    kafka_sasl_mechanism: str = ""  # "SCRAM-SHA-512"
    kafka_sasl_username: str = ""
    kafka_sasl_password: str = ""
    kafka_ssl_ca_location: str = ""  # path of the mounted cluster CA certificate (ca.crt)
    # B4: message format of the Kafka values. "json" until the Avro migration is merged.
    kafka_value_format: Literal["json", "avro"] = "json"
    schema_registry_url: str = ""  # required when kafka_value_format = "avro"

    # Data lake (C, D). Cluster: hdfs://hdfs-namenode.storage:8020/lake
    lake_root: str = "file:///tmp/crypto-lake"
    # Structured Streaming checkpoints (C). Defaults to `${lake_root}/_checkpoints`.
    checkpoint_root: str = ""
    # Storage of the tables in contracts.ICEBERG_TABLES (common/lake.py). The catalog itself is Spark configuration
    # (conf/spark-defaults.conf: spark.sql.catalog.<name>.*).
    lake_format: Literal["parquet", "iceberg"] = "parquet"
    iceberg_catalog: str = "lake"

    # Cassandra serving layer (C, D, E)
    cassandra_hosts: str = "localhost"
    cassandra_keyspace: str = "crypto"
    cassandra_username: str = ""  # A5: from a Secret; empty = no auth (local profile)
    cassandra_password: str = ""

    # Hive Metastore (A3). Jobs that need a persistent catalog opt in; empty = Spark's in-memory catalog.
    hive_metastore_uri: str = ""  # cluster: thrift://hive-metastore.storage:9083

    # Shared
    symbols_file: str = "conf/symbols.yaml"
    log_level: str = "INFO"

    # Producers' Prometheus endpoint (B)
    metrics_port: int = 8000

    @model_validator(mode="after")
    def _derive_paths(self) -> Settings:
        self.lake_root = self.lake_root.rstrip("/")
        if not self.checkpoint_root:
            self.checkpoint_root = f"{self.lake_root}/_checkpoints"
        if self.kafka_value_format == "avro" and not self.schema_registry_url:
            raise ValueError("CRYPTO_KAFKA_VALUE_FORMAT=avro needs CRYPTO_SCHEMA_REGISTRY_URL")
        return self

    @property
    def cassandra_host_list(self) -> list[str]:
        return [h.strip() for h in self.cassandra_hosts.split(",") if h.strip()]

    def lake_path(self, *parts: str) -> str:
        """Join `lake_root` with relative lake paths, e.g. `lake_path(contracts.LAKE_SILVER_TRADES)`."""
        return "/".join([self.lake_root, *(p.strip("/") for p in parts)])

    # ---- Kafka client options (A5). The one place that maps the CRYPTO_KAFKA_* settings to client options, so
    # jobs and producers never build security options themselves. With the local defaults (PLAINTEXT, no SASL,
    # no CA) both return only bootstrap servers + security protocol, i.e. exactly the pre-A5 behaviour.

    def kafka_client_config(self) -> dict[str, str]:
        """librdkafka / confluent_kafka connection settings (B's producers and pollers)."""
        conf = {"bootstrap.servers": self.kafka_bootstrap, "security.protocol": self.kafka_security_protocol}
        if self.kafka_sasl_mechanism:
            conf |= {
                "sasl.mechanisms": self.kafka_sasl_mechanism,
                "sasl.username": self.kafka_sasl_username,
                "sasl.password": self.kafka_sasl_password,
            }
        if self.kafka_ssl_ca_location:
            conf["ssl.ca.location"] = self.kafka_ssl_ca_location
        return conf

    def spark_kafka_options(self, source: bool = True) -> dict[str, str]:
        """Options for Spark's Kafka source/sink (`.options(**settings.spark_kafka_options())`), C's and D's jobs.

        `source=True` also sets `groupIdPrefix` to the SASL user, so consumer groups are named `<user>-...` and the
        user's ACL can be limited to its own group prefix (Spark's default prefix is `spark-kafka-source`).
        """
        opts = {
            "kafka.bootstrap.servers": self.kafka_bootstrap,
            "kafka.security.protocol": self.kafka_security_protocol,
        }
        if self.kafka_sasl_mechanism:
            module = {
                "PLAIN": "org.apache.kafka.common.security.plain.PlainLoginModule",
            }.get(self.kafka_sasl_mechanism.upper(), "org.apache.kafka.common.security.scram.ScramLoginModule")
            opts |= {
                "kafka.sasl.mechanism": self.kafka_sasl_mechanism,
                "kafka.sasl.jaas.config": (
                    f'{module} required username="{self.kafka_sasl_username}" password="{self.kafka_sasl_password}";'
                ),
            }
            if source and self.kafka_sasl_username:
                opts["groupIdPrefix"] = self.kafka_sasl_username
        if self.kafka_ssl_ca_location:
            # kafka-clients reads a PEM CA file directly (no JKS truststore to build).
            opts |= {"kafka.ssl.truststore.type": "PEM", "kafka.ssl.truststore.location": self.kafka_ssl_ca_location}
        return opts

    def spark_cassandra_conf(self) -> dict[str, str]:
        """Spark Cassandra Connector settings: hosts, plus auth when CRYPTO_CASSANDRA_USERNAME is set (A5)."""
        conf = {"spark.cassandra.connection.host": self.cassandra_hosts}
        if self.cassandra_username:
            conf |= {
                "spark.cassandra.auth.username": self.cassandra_username,
                "spark.cassandra.auth.password": self.cassandra_password,
            }
        return conf


settings = Settings()
