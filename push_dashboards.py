"""
push_dashboards.py
------------------
Push semua Grafana dashboard JSON ke Grafana via REST API.
Jalankan script ini setiap kali ada perubahan pada generate_dashboards.py:

    python push_dashboards.py

Script ini otomatis:
  1. Generate JSON terbaru dari generate_dashboards.py
  2. Push ke Grafana (overwrite jika sudah ada)
"""
import json
import urllib.request
import urllib.error
import base64
import os
import subprocess
import sys

# ── Config ────────────────────────────────────────────────────────────────────
GRAFANA_URL  = os.getenv("GRAFANA_URL", "http://localhost:3000")
GRAFANA_USER = os.getenv("GRAFANA_USER", "admin")
GRAFANA_PASS = os.getenv("GRAFANA_PASS", "changeme")

DASHBOARD_DIR = os.path.join(os.path.dirname(__file__), "grafana", "dashboards")
DASHBOARD_FILES = ["quake_batch.json", "quake_stream.json", "pipeline_monitoring.json"]

# ── Step 1: Generate fresh JSON ───────────────────────────────────────────────
print("[1/2] Generating dashboard JSON...")
gen_script = os.path.join(os.path.dirname(__file__), "generate_dashboards.py")
result = subprocess.run([sys.executable, gen_script], capture_output=True, text=True)
if result.returncode != 0:
    print(f"    ERROR generating dashboards: {result.stderr}")
    sys.exit(1)
print(f"    {result.stdout.strip()}")

# ── Step 2: Push to Grafana ───────────────────────────────────────────────────
print(f"[2/2] Pushing to Grafana at {GRAFANA_URL}...")
cred = base64.b64encode(f"{GRAFANA_USER}:{GRAFANA_PASS}".encode()).decode()
headers = {
    "Authorization": f"Basic {cred}",
    "Content-Type": "application/json",
}

success = 0
failed  = 0

for fname in DASHBOARD_FILES:
    fpath = os.path.join(DASHBOARD_DIR, fname)
    if not os.path.exists(fpath):
        print(f"    [SKIP] {fname}: file not found")
        continue

    with open(fpath, encoding="utf-8") as f:
        dashboard_json = json.load(f)

    # Remove id so Grafana handles create-or-update correctly
    dashboard_json.pop("id", None)

    payload = json.dumps({
        "dashboard": dashboard_json,
        "overwrite": True,
        "folderId": 0,
        "message": f"Auto-pushed by push_dashboards.py",
    }).encode("utf-8")

    req = urllib.request.Request(
        f"{GRAFANA_URL}/api/dashboards/db",
        data=payload,
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            result = json.loads(resp.read())
            uid   = result.get("uid", "?")
            status = result.get("status", "?")
            print(f"    [OK] {fname}: uid={uid}, status={status}")
            success += 1
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        print(f"    [ERR] {fname}: HTTP {e.code} - {body[:200]}")
        failed += 1
    except Exception as e:
        print(f"    [ERR] {fname}: {e}")
        failed += 1

print(f"\nDone: {success} pushed, {failed} failed.")
if failed > 0:
    sys.exit(1)
