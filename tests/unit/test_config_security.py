"""Kafka / Cassandra client option helpers in cryptopipe.config (A5)."""

from __future__ import annotations

from cryptopipe.config import Settings

SECURE_ENV = {
    "CRYPTO_KAFKA_BOOTSTRAP": "crypto-kafka-bootstrap.kafka:9093",
    "CRYPTO_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
    "CRYPTO_KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
    "CRYPTO_KAFKA_SASL_USERNAME": "stream-bronze",
    "CRYPTO_KAFKA_SASL_PASSWORD": "s3cret",
    "CRYPTO_KAFKA_SSL_CA_LOCATION": "/etc/kafka-ca/ca.crt",
}


def _clean(monkeypatch):
    for var in [*SECURE_ENV, "CRYPTO_CASSANDRA_USERNAME", "CRYPTO_CASSANDRA_PASSWORD", "CRYPTO_CASSANDRA_HOSTS"]:
        monkeypatch.delenv(var, raising=False)


def test_plaintext_defaults_are_unchanged(monkeypatch):
    _clean(monkeypatch)
    s = Settings(_env_file=None)
    assert s.kafka_client_config() == {"bootstrap.servers": "localhost:9092", "security.protocol": "PLAINTEXT"}
    assert s.spark_kafka_options() == {
        "kafka.bootstrap.servers": "localhost:9092",
        "kafka.security.protocol": "PLAINTEXT",
    }
    assert s.spark_cassandra_conf() == {"spark.cassandra.connection.host": "localhost"}


def test_sasl_ssl_librdkafka(monkeypatch):
    _clean(monkeypatch)
    for key, value in SECURE_ENV.items():
        monkeypatch.setenv(key, value)
    assert Settings(_env_file=None).kafka_client_config() == {
        "bootstrap.servers": "crypto-kafka-bootstrap.kafka:9093",
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": "stream-bronze",
        "sasl.password": "s3cret",
        "ssl.ca.location": "/etc/kafka-ca/ca.crt",
    }


def test_sasl_ssl_spark(monkeypatch):
    _clean(monkeypatch)
    for key, value in SECURE_ENV.items():
        monkeypatch.setenv(key, value)
    s = Settings(_env_file=None)
    opts = s.spark_kafka_options()
    assert opts["kafka.security.protocol"] == "SASL_SSL"
    assert opts["kafka.sasl.mechanism"] == "SCRAM-SHA-512"
    assert opts["kafka.sasl.jaas.config"] == (
        'org.apache.kafka.common.security.scram.ScramLoginModule required username="stream-bronze" password="s3cret";'
    )
    assert opts["kafka.ssl.truststore.type"] == "PEM"
    assert opts["kafka.ssl.truststore.location"] == "/etc/kafka-ca/ca.crt"
    assert opts["groupIdPrefix"] == "stream-bronze"  # ACL: group prefix = user name
    assert "groupIdPrefix" not in s.spark_kafka_options(source=False)


def test_cassandra_auth(monkeypatch):
    _clean(monkeypatch)
    monkeypatch.setenv("CRYPTO_CASSANDRA_HOSTS", "cassandra.storage")
    monkeypatch.setenv("CRYPTO_CASSANDRA_USERNAME", "writer")
    monkeypatch.setenv("CRYPTO_CASSANDRA_PASSWORD", "pw")
    assert Settings(_env_file=None).spark_cassandra_conf() == {
        "spark.cassandra.connection.host": "cassandra.storage",
        "spark.cassandra.auth.username": "writer",
        "spark.cassandra.auth.password": "pw",
    }
