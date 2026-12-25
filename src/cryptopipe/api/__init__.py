"""HTTP and WebSocket API of the web app. Reads Cassandra (today), Trino (history) and Kafka (live prices, reference
data); Redis only caches. No Spark, no JVM: nothing here may import `cryptopipe.contracts` (it needs pyspark)."""
