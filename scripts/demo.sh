#!/usr/bin/env bash
# Walks through the closed loop against a running API (make run, make up, or a port-forward).
set -euo pipefail
API="${API:-http://localhost:8080}"
j() { python3 -m json.tool; }
say() { printf "\n\033[1m== %s\033[0m\n" "$*"; }

say "Waiting 75 s for telemetry baselines and ML models to train"
sleep 75

say "1. Bad config push on AGG-N (should auto-rollback)"
curl -s -X POST "$API/chaos/bad_config" | j
sleep 20
curl -s "$API/incidents?status=resolved" | j

say "2. 5G core pod crash (high risk: waits for approval)"
curl -s -X POST "$API/chaos/core_pod_crash" > /dev/null
sleep 8
INC=$(curl -s "$API/incidents?status=awaiting_approval" | python3 -c "import sys,json;print(json.load(sys.stdin)[0]['incident_id'])")
echo "Pending approval: $INC"
curl -s "$API/incidents/$INC" | python3 -c "import sys,json;d=json.load(sys.stdin);print(d['proposed']['description']);print(d['reasons'])"
say "Approving $INC"
curl -s -X POST "$API/incidents/$INC/approve" -H 'content-type: application/json' -d '{"approver":"oncall@example.com"}' | j
sleep 15

say "3. Zero-touch provisioning of a new site"
curl -s -X POST "$API/ztp" -H 'content-type: application/json' -d '{"serial":"SN-7Q2W9E4R"}' > /dev/null
sleep 4
curl -s "$API/ztp" | j

say "4. Copilot summary of the last incident"
curl -s "$API/incidents/$INC" | python3 -c "import sys,json;print(json.load(sys.stdin).get('summary','(pending)'))"

say "5. KPIs and ROI"
curl -s "$API/kpis" | j
curl -s "$API/roi?incidents_per_month=900&auto_share=0.55" | j
