# deploy/vm/: the team's cloud VM

The whole stack runs on **one Ubuntu VM with kind**, with the same scripts as on a laptop (owner **A**, task A1).
Everyone uses this one cluster, for measurements and for the demo. No firewall ports are opened: the UIs and Kafka
are reached through an SSH tunnel.

| | Value | Why |
|---|---|---|
| VM | GCP `e2-standard-8` (8 vCPU, 32 GB), Ubuntu 24.04, 200 GB `pd-balanced` | full stack + both streams + batch jobs with headroom; the free trial's 8-vCPU limit |
| Zone | `asia-southeast1-b` (Singapore) | close to Vietnam; not the US (Binance blocks US IPs). Backup: `asia-northeast1-b` (Tokyo) |
| Cost | ~US$0.33/h running; ~US$24/month disk (also while stopped) | ~US$80 for 4 weeks at 6 h/day; ~US$265/month if left running |
| Access | Google accounts with OS Login, SSH tunnel | no shared keys, nothing public |

Measured on this VM (`PROFILE=local-ha`, both streams, producers, pollers, monitoring; 2026-12-06): 13.1 GiB working
set and 16.0 GiB requested of 31.3 GiB (spark 4.3 / storage 3.6 / kafka 2.9 / kube-system 1.4 / monitoring
0.8 GiB); disk 112 of 193 GB used (HDFS `/lake` 30.7 GB, of which the raw archive 26.7 GB; images 15.6 GB). First bring-up:
`make build-images` 3 min, `make deploy` 328 s; after a VM start, `make vm-start` 30-40 s.

## 1. Create the VM (once, from the laptop)

Use the gcloud CLI in WSL/Linux/macOS (or Cloud Shell). Creating resources costs money: the project owner runs these.

```bash
P=<project-id>; Z=asia-southeast1-b
gcloud config set project $P && gcloud services enable compute.googleapis.com billingbudgets.googleapis.com

# Budget alert before anything else: e-mails at 50/90/100 % of US$100 (it alerts only; stopping the VM saves money)
gcloud billing budgets create --billing-account=$(gcloud billing projects describe $P --format='value(billingAccountName.basename())') \
  --display-name=crypto-capstone --budget-amount=100USD --filter-projects=projects/$P \
  --threshold-rule=percent=0.5 --threshold-rule=percent=0.9 --threshold-rule=percent=1.0

gcloud compute instances create crypto-vm --zone=$Z --machine-type=e2-standard-8 \
  --image-family=ubuntu-2404-lts-amd64 --image-project=ubuntu-os-cloud \
  --boot-disk-size=200GB --boot-disk-type=pd-balanced --metadata=enable-oslogin=TRUE --labels=project=crypto-capstone

# Auto-shutdown every night at 23:00 Vietnam time, so a forgotten VM does not burn credit
gcloud compute resource-policies create instance-schedule nightly-stop --region=${Z%-*} \
  --vm-stop-schedule="0 23 * * *" --timezone=Asia/Ho_Chi_Minh
gcloud compute instances add-resource-policies crypto-vm --zone=$Z --resource-policies=nightly-stop
```

If the schedule never stops the VM, the Compute Engine service agent lacks permission: grant
`service-<project-number>@compute-system.iam.gserviceaccount.com` the role `Compute Instance Admin (v1)`.
Check both: `gcloud billing budgets list --billing-account=...` and
`gcloud compute instances describe crypto-vm --zone=$Z --format='value(resourcePolicies)'`.

First login, then check the exchanges accept this IP (403/451 = blocked: recreate the VM in Tokyo):

```bash
gcloud compute ssh crypto-vm --zone=$Z
curl -s -o /dev/null -w "binance %{http_code}\n" https://api.binance.com/api/v3/ping    # want 200
```

## 2. Bootstrap and first bring-up (on the VM)

```bash
curl -fsSL https://raw.githubusercontent.com/MinhDucNguyen9705/Big-data-Capstone-Project/main/deploy/scripts/vm-bootstrap.sh | bash
exit   # log in again so the docker group applies
```

(Until the `platform` branch is merged into `main`: `git clone` the repo, `git checkout platform`, and run
`bash deploy/scripts/vm-bootstrap.sh` from the clone.) [`vm-bootstrap.sh`](../scripts/vm-bootstrap.sh) is idempotent (rerun it any time; ~10 s when nothing is missing):
Docker Engine (MTU set to the network's 1460, Docker Hub mirror `mirror.gcr.io`), kind 0.33.0, kubectl, helm 4.3.1,
Python 3.11 venv, inotify limits, clone + `make install`. Then, inside `tmux new -s crypto`:

```bash
cd ~/Big-data-Capstone-Project
make cluster-up
make build-images
docker tag cryptopipe-spark:latest cryptopipe-spark:dev && bash -c '. deploy/scripts/lib.sh; kind_load cryptopipe-spark:dev'
make deploy WITH_JOBS=1      # the VM runs PROFILE=local-ha (3 brokers RF 3, 3 DataNodes): add PROFILE=local-ha
make smoke
```

The stream manifests use `cryptopipe-spark:dev`, which `make build-images` does not produce: hence the tag line,
also after every rebuild. Historical data: `docs/getting-started.md` section B9 (archive download Job straight into
HDFS, then the backfill SparkApplications).

## 3. Every day

| Where | Command |
|---|---|
| laptop | `gcloud compute instances start crypto-vm --zone=asia-southeast1-b` |
| VM | `make vm-start`: waits for the cluster, removes Unknown/Failed pods and orphaned executors, re-applies a FAILED stream, smoke test |
| laptop | `make vm-tunnel` (or `VM=user@host` for plain ssh): Grafana http://localhost:3000, HDFS http://localhost:9870, History Server http://localhost:18080, Kafka 127.0.0.1:9092 |
| laptop | `gcloud compute instances stop crypto-vm --zone=asia-southeast1-b` (or `sudo poweroff` on the VM); whoever is last says so in the chat |

`gcloud compute instances ...` does not work from the VM itself (its service account has no Compute scope).
Grafana password: `kubectl -n monitoring get secret cryptopipe-grafana-admin -o jsonpath='{.data.admin-password}' | base64 -d`.

## 4. Teammates

The project owner grants each teammate's Google account `roles/compute.osAdminLogin`, `roles/compute.viewer` and
`roles/iam.serviceAccountUser` (plus `roles/compute.instanceAdmin.v1` to start/stop the VM):

```bash
for r in roles/compute.osAdminLogin roles/compute.viewer roles/iam.serviceAccountUser; do
  gcloud projects add-iam-policy-binding $P --member=user:<teammate>@gmail.com --role=$r --condition=None >/dev/null
done
```

The teammate then runs `gcloud compute ssh crypto-vm --zone=asia-southeast1-b`, and on the VM once:
`sudo usermod -aG docker $USER`, log in again, `kind export kubeconfig --name crypto`, and clone the repo into their
home (`bash deploy/scripts/vm-bootstrap.sh` does the clone and venv). One cluster, one clone per person. Only A runs
`cluster-up` / `cluster-down` / platform `make deploy`; each member applies only their own jobs; heavy runs
(backfill, load tests, drills) get a time slot.

## 5. Problems seen on this VM

| Symptom | Fix |
|---|---|
| image pulls stall (`ContainerCreating` for minutes) | MTU 1460 (bootstrap sets it; an existing `kind` network needs recreating). A hung pull blocks every later pull on that node: `docker exec <node> systemctl restart kubelet` |
| `ghcr.io` pulls at ~40-500 KB/s (spark-operator image) | pull on the host or fetch the layers in parallel, `docker load`, then `kind_load` the image |
| streams `ErrImageNeverPull` / old code after a rebuild | re-tag `cryptopipe-spark:dev` and `kind_load` it (section 2) |
| nodes `NotReady` 10+ min after a start | `sudo systemctl restart docker`, then `make vm-start`. `make cluster-down` deletes all HDFS and Cassandra data |
| `make install`: `requires a different Python` | `rm -rf .venv && make install PYTHON=python3.11` |

Other clouds: `vm-bootstrap.sh` runs on any Ubuntu 24.04 amd64 VM (Azure `Standard_D8s_v5`, DigitalOcean 8 vCPU /
32 GB); use that cloud's budget alert and auto-shutdown (Azure: `az vm auto-shutdown -g <rg> -n crypto-vm --time 1600`,
UTC) and `make vm-tunnel VM=<user>@<ip>`.
