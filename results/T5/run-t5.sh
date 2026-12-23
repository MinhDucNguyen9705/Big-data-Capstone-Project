#!/usr/bin/env bash
# T5: Avro on the live topics for 10 min (WITH_AVRO path = enable-avro.sh from final/T5-avro), wire + decode checks,
# schema evolution on a scratch subject/topic, then back to JSON (disable-avro.sh). Outputs in ~/results/T5.
set -uo pipefail
R=~/results/T5; K="kubectl --context kind-crypto"; WT=~/wt-T5; MINUTES=${MINUTES:-10}
P="/api/v1/namespaces/monitoring/services/crypto-monitoring-prometheus:9090/proxy/api/v1"
log() { echo "$(date -u +%FT%TZ) $*" | tee -a $R/timeline.txt; }
runjob() {  # runjob NAME SCRIPT ARGS -> logs to $R/NAME.log
  $K -n ingest delete job "$1" --ignore-not-found --wait=true >/dev/null
  sed "s/__NAME__/$1/; s/__SCRIPT__/$2/; s/__ARGS__/$3/" $R/job.yaml | $K apply -f - >/dev/null
  $K -n ingest wait job/"$1" --for=condition=Complete --timeout=300s >/dev/null || $K -n ingest wait job/"$1" --for=condition=Failed --timeout=5s >/dev/null
  $K -n ingest logs job/"$1" > $R/"$1".log 2>&1; cat $R/"$1".log
}
$K -n ingest create configmap t5-scripts --from-file=$R/evolution.py --from-file=$R/wire_check.py --dry-run=client -o yaml | $K apply -f - >/dev/null
log "baseline (JSON) wire check"; runjob t5-wire-before wire_check.py '"300"'
log "enable-avro start"
( cd $WT && PROFILE=local-ha bash deploy/schema-registry/enable-avro.sh ) > $R/enable-avro.log 2>&1; rc=$?
log "enable-avro done rc=$rc"; [[ $rc == 0 ]] || { tail -20 $R/enable-avro.log; exit 1; }
t0=$(date -u +%s)
for i in $(seq 1 $MINUTES); do sleep 60
  { date -u +%T; $K -n spark get sparkapplications --no-headers -o custom-columns=N:.metadata.name,S:.status.applicationState.state,A:.status.executionAttempts | grep stream-; $K -n ingest get pods --no-headers | grep producer; } >> $R/during.txt
done
t1=$(date -u +%s); log "Avro window $(date -u -d @$t0 +%T)-$(date -u -d @$t1 +%T)"
log "wire check (Avro)"; runjob t5-wire-avro wire_check.py '"500"'
q() { $K get --raw "$P/query_range?query=$(python3 -c 'import sys,urllib.parse;print(urllib.parse.quote(sys.argv[1]))' "$1")&start=$t0&end=$t1&step=60" > "$R/prom-$2.json"; }
q 'sum by (topic) (rate(crypto_ingest_messages_sent_total[2m]))' producer_msgs_per_s
q 'sum(rate(crypto_ingest_delivery_errors_total[5m]))' delivery_errors_per_s
q 'max by (query) (crypto_stream_offset_lag)' offset_lag
q 'sum by (query) (crypto_stream_rejects_total)' rejects_total
q '{job="cryptopipe-spark",__name__=~"metrics_.*_spark_streaming_.*_processingRate_total_Value"}' processing_rate
q 'max by (query) (crypto_stream_trigger_duration_seconds)' trigger_duration_s
q 'sum(increase(crypto_ingest_dlq_total[10m]))' dlq
log "schema evolution (scratch topic tmp.avro-evolution)"
cat <<'Y' | $K apply -f - >/dev/null
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata: { name: tmp-avro-evolution, namespace: kafka, labels: { strimzi.io/cluster: crypto } }
spec: { topicName: tmp.avro-evolution, partitions: 1, replicas: 1 }
Y
$K -n kafka wait kafkatopic/tmp-avro-evolution --for=condition=Ready --timeout=120s >/dev/null
runjob t5-evolution evolution.py '"tmp.avro-evolution"'
$K -n kafka delete kafkatopic tmp-avro-evolution --wait=true >/dev/null; log "scratch topic deleted"
log "disable-avro start"
( cd $WT && PROFILE=local-ha bash deploy/schema-registry/disable-avro.sh ) > $R/disable-avro.log 2>&1; log "disable-avro done rc=$?"
sleep 120; log "wire check (back to JSON)"; runjob t5-wire-after wire_check.py '"300"'
$K -n ingest delete configmap t5-scripts >/dev/null
echo T5_DONE
