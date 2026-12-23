#!/usr/bin/env bash
# T4: 30 minutes of the whole stack, measured from Prometheus/Alertmanager (through the API server proxy).
set -uo pipefail
R=~/results/T4/stack-30min; K="kubectl --context kind-crypto"
P="/api/v1/namespaces/monitoring/services/crypto-monitoring-prometheus:9090/proxy/api/v1"
A="/api/v1/namespaces/monitoring/services/crypto-monitoring-alertmanager:9093/proxy/api/v2"
DURATION=${DURATION:-1800}
start=$(date -u +%s); echo "start $(date -u +%FT%TZ)" > $R/window.txt
while (( $(date -u +%s) - start < DURATION )); do
  { date -u +%T; $K top nodes --no-headers; } >> $R/top-nodes.txt; sleep 60
done
end=$(date -u +%s); echo "end $(date -u +%FT%TZ)" >> $R/window.txt
q() { $K get --raw "$P/query_range?query=$(python3 -c 'import sys,urllib.parse;print(urllib.parse.quote(sys.argv[1]))' "$1")&start=$start&end=$end&step=60" > "$R/$2.json"; }
q 'sum by (topic) (rate(crypto_ingest_messages_sent_total[2m]))' producer_msgs_per_s
q 'max by (source) (crypto_ingest_event_lag_seconds)' producer_event_lag_s
q 'max by (query) (crypto_stream_offset_lag)' spark_offset_lag
q '{job="cryptopipe-spark",__name__=~"metrics_.*_spark_streaming_.*_processingRate_total_Value"}' spark_processing_rate
q '{job="cryptopipe-spark",__name__=~"metrics_.*_spark_streaming_.*_inputRate_total_Value"}' spark_input_rate
q '{job="cryptopipe-spark",__name__=~"metrics_.*_spark_streaming_.*_latency_Value"}' spark_trigger_latency_ms
q 'ALERTS{alertstate="firing"}' alerts_firing
q 'sum(rate(crypto_ingest_delivery_errors_total[5m]))' delivery_errors_per_s
q 'sum(increase(crypto_ingest_reconnects_total[30m]))' reconnects_30m
q 'max by (query) (crypto_stream_trigger_duration_seconds)' stream_trigger_duration_s
q 'sum by (query) (crypto_stream_rejects_total)' stream_rejects_total
$K get --raw "$A/alerts" > $R/alertmanager-alerts.json
echo STACK_DONE
