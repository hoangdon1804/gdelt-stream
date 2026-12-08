#!/usr/bin/env bash
# Create the 3 GCE nodes for the k3s cluster. BILLABLE: stop the VMs when not in use.
# Sized for the free-trial quota (12 vCPU across all regions, 250 GB SSD per region).
# Usage: ./infra/gcp-create-vms.sh            # create
#        ./infra/gcp-create-vms.sh stop|start # pause / resume (disks are still billed while stopped)
set -euo pipefail
GCLOUD=${GCLOUD:-$(command -v gcloud || echo "$HOME/google-cloud-sdk/bin/gcloud")}
PROJECT=${PROJECT:-gdelt-bigdata}
ZONE=${ZONE:-asia-southeast1-b}
NODES=(gdelt-1 gdelt-2 gdelt-3)

case ${1:-create} in
  create)
    "$GCLOUD" compute instances create "${NODES[@]}" --project="$PROJECT" --zone="$ZONE" \
      --machine-type=e2-standard-4 \
      --image-family=ubuntu-2404-lts-amd64 --image-project=ubuntu-os-cloud \
      --boot-disk-size=80GB --boot-disk-type=pd-balanced ;;
  stop|start)
    "$GCLOUD" compute instances "$1" "${NODES[@]}" --project="$PROJECT" --zone="$ZONE" ;;
  *) echo "usage: $0 [create|stop|start]" >&2; exit 2 ;;
esac
