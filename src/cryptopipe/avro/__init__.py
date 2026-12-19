# Owner: B | Task: B4
"""Avro values on Kafka with an Apicurio Schema Registry (Confluent-compatible API), behind
`CRYPTO_KAFKA_VALUE_FORMAT=avro` (default `json`).

  schemas.py   .avsc generated from the contract models, local BACKWARD compatibility check
  registry.py  ccompat REST client (register, lookups, compatibility)
  codec.py     Confluent wire format, the producers' AvroSerializer, record decoding
  spark.py     decode_kafka_values: Avro (or legacy JSON) Kafka values -> the JSON strings every parser expects
"""
