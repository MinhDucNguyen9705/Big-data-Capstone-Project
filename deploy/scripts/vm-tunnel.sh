#!/usr/bin/env bash
# SSH tunnel from the laptop to the VM's UIs and Kafka (owner A, A1). Run ON THE LAPTOP (Linux, macOS or WSL; on
# Windows not from PowerShell: gcloud there uses PuTTY, which handles -L differently).
# kind publishes these ports on the VM's localhost; the tunnel brings them to the laptop's localhost. No firewall
# port is opened. Kafka needs both 9092 and 9093: the bootstrap answers on 9092 and advertises broker 0 as
# 127.0.0.1:9093 (PLAINTEXT cluster only; with SECURE=1 there is no NodePort listener).
#
#   make vm-tunnel                                   # gcloud compute ssh crypto-vm (zone asia-southeast1-b)
#   make vm-tunnel VM=crypto-vm ZONE=asia-northeast1-b
#   make vm-tunnel VM=me@203.0.113.7                 # plain ssh (any cloud): VM contains @ or SSH=ssh
#   PORTS="3000 9870" make vm-tunnel                 # only some ports; DRY_RUN=1 prints the command only
#   LOCAL_OFFSET=10000 make vm-tunnel                # local ports +10000 if busy (breaks Kafka: it advertises 9093)
set -euo pipefail
VM="${VM:-crypto-vm}"
ZONE="${ZONE:-asia-southeast1-b}"
PORTS="${PORTS:-3000 9870 18080 4040 9092 9093}"
LOCAL_OFFSET="${LOCAL_OFFSET:-0}"
SSH="${SSH:-}"
[[ -n "$SSH" ]] || { [[ "$VM" == *@* ]] && SSH=ssh || SSH=gcloud; }

forwards=()
for p in $PORTS; do forwards+=(-L "$((p + LOCAL_OFFSET)):localhost:$p"); done
if [[ "$SSH" == gcloud ]]; then
  command -v gcloud >/dev/null || { echo "gcloud not found: install the gcloud CLI, or use VM=user@host (plain ssh)" >&2; exit 1; }
  cmd=(gcloud compute ssh "$VM" --zone "$ZONE" -- -N -o ExitOnForwardFailure=yes "${forwards[@]}")
else
  cmd=(ssh -N -o ExitOnForwardFailure=yes "${forwards[@]}" "$VM")
fi
echo "${cmd[*]}"
echo "open: Grafana http://localhost:$((3000 + LOCAL_OFFSET))  HDFS http://localhost:$((9870 + LOCAL_OFFSET))  History Server http://localhost:$((18080 + LOCAL_OFFSET))"
[[ "${DRY_RUN:-0}" == 1 ]] && exit 0
echo "(Ctrl-C closes the tunnel; it prints nothing while open)"
exec "${cmd[@]}"
