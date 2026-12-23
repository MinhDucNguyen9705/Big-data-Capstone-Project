# deploy/drills/

Failure drills with timings (owner **A**, task A6). Each script injects one fault, prints timestamped lines
(`T+` = seconds since the fault) and ends with a `RESULT` block for the notes. They run on the VM with
`PROFILE=local-ha`: the cloud overlays' replication on kind (3 Kafka brokers, RF 3, `min.insync.replicas` 2;
3 HDFS DataNodes, `dfs.replication` 3).

```bash
export PROFILE=local-ha
bash deploy/drills/prepare-local-ha.sh          # once: add brokers + DataNode, move partitions to RF 3, setrep 3
bash deploy/drills/kafka-broker-down.sh         # RATE=2000 DURATION=180 FAULT_AT=45 BROKER=2
bash deploy/drills/datanode-down.sh             # N=2; HOLD=720 keeps it down until the NameNode declares it dead
bash deploy/drills/namenode-down.sh
bash deploy/drills/cassandra-down.sh            # single-node Cassandra: a full serving-store outage (with E)
bash deploy/drills/stream-driver-kill.sh        # APP=stream-bronze|stream-ohlcv (with C; C3 = full exactly-once test)
bash deploy/drills/hdfs-snapshot-restore.sh     # TABLE=klines DATE=<yyyy-mm-dd>
```

| Drill | Fault | Measured |
|---|---|---|
| `kafka-broker-down` | delete a broker pod during an `acks=all` producer run | ISR shrink, broker back, ISR full, producer errors/retries, live producers' delivery errors, messages lost (acked − in topic) |
| `datanode-down` | delete (or scale away) one DataNode | live DataNodes, under-replicated blocks, time until back to the pre-fault level, stream apps |
| `namenode-down` | delete `hdfs-namenode-0` | NameNode back, safe mode off, time until both streams commit again, duplicates/gaps in bronze |
| `cassandra-down` | delete `cassandra-0` | CQL downtime, stream-ohlcv errors and restarts, time until candles are written again |
| `stream-driver-kill` | delete a streaming driver mid-batch | restart time, first new batch, duplicates and offset gaps in bronze |
| `hdfs-snapshot-restore` | delete a `silver` partition, restore from `.snapshot` | restore time, files/bytes/rows before and after |

Notes:
* The drills are disruptive by design: run them when nobody else is measuring (the heavy-run time slots).
* `kafka-broker-down` writes to its own topic `tmp.drill-broker` (created and deleted by the script). With
  SECURE=1 the scripts authenticate as `platform-tools` (`kafka_cli` in `deploy/scripts/lib.sh`).
* The KRaft controller is a single voter on node 0 (static quorum), so the brokers 1 and 2 are broker-only;
  deleting node 0 is a controller outage too, which is a different drill.

Last measured on the team VM (2026-12-22, `local-ha`, live feeds; results/T4/drills/summary.txt):

| Drill | Result |
|---|---|
| `kafka-broker-down` | 0 of 360,000 acked messages lost; ISR full again after 39.8 s |
| `datanode-down` | DataNode back after 18.1 s |
| `namenode-down` | safe mode off after 57.6 s; streams committing again after 130–158 s; 0 duplicates or gaps |
| `cassandra-down` | 54.2 s CQL outage; candles written again after 131.6 s |
| `stream-driver-kill` | driver back after 9.6 s; 0 duplicates or gaps in bronze |
| `hdfs-snapshot-restore` | restored in 8.9 s; files, bytes and rows match |
