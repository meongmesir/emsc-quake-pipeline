"""
generate_dashboards.py - Generate Grafana dashboard JSON files.

Creates 3 dashboards:
  1. quake_batch.json    — Historical batch data with ML clustering
  2. quake_stream.json   — Real-time stream data map & feed
  3. pipeline_monitoring.json — Pipeline health & audit trail
"""
import json
import os

OUTPUT_DIR = 'e:/IPBD/emsc-quake-pipeline/grafana/dashboards'
DS = {"type": "postgres", "uid": "postgres_uid"}

_panel_id = [1]
def next_id():
    _panel_id[0] += 1
    return _panel_id[0]

# ─── Helper ─────────────────────────────────────────────────────────────────

def stat_panel(title, sql, x, y, w=6, h=4, unit="short", color="blue", decimals=0):
    return {
        "id": next_id(),
        "type": "stat",
        "title": title,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": {
            "defaults": {
                "color": {"mode": "fixed", "fixedColor": color},
                "thresholds": {"mode": "absolute", "steps": [{"color": color, "value": None}]},
                "unit": unit,
                "decimals": decimals,
            }
        },
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "orientation": "auto", "textMode": "auto", "colorMode": "background"},
        "targets": [{"datasource": DS, "rawSql": sql, "format": "table"}]
    }

def stat_panel_text(title, sql, x, y, w=6, h=4, color="green"):
    """Stat panel for text values (timestamps, strings)."""
    return {
        "id": next_id(),
        "type": "stat",
        "title": title,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": {
            "defaults": {
                "color": {"mode": "fixed", "fixedColor": color},
                "unit": "dateTimeFromNow",
                "decimals": 0,
            }
        },
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "orientation": "auto", "textMode": "auto", "colorMode": "background"},
        "targets": [{"datasource": DS, "rawSql": sql, "format": "table"}]
    }

def geomap_panel(title, sql, x, y, w=14, h=12, color_fixed=None, color_field=None, size_field="magnitude"):
    """
    Geomap with marker layer.
    """
    if color_fixed:
        layer_color = {"fixed": color_fixed}
    else:
        layer_color = {"field": color_field}

    return {
        "id": next_id(),
        "type": "geomap",
        "title": title,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [{"datasource": DS, "rawSql": sql, "format": "table"}],
        "options": {
            "view": {"id": "zero", "lat": 0, "lon": 0, "zoom": 1},
            "basemap": {"type": "carto", "config": {"theme": "dark"}},
            "layers": [{
                "type": "markers",
                "name": "Clusters",
                "location": {
                    "mode": "auto",
                    "latitude": "latitude",
                    "longitude": "longitude"
                },
                "color": layer_color,
                "size": {"field": size_field},
                "tooltip": True,
                "opacity": 0.8,
            }],
            "controls": {"showZoom": True, "showAttribution": True},
            "tooltip": {"mode": "details"},
        }
    }


def table_panel(title, sql, x, y, w=10, h=12, columns=None):
    panel = {
        "id": next_id(),
        "type": "table",
        "title": title,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [{"datasource": DS, "rawSql": sql, "format": "table"}],
        "options": {"sortBy": []},
        "fieldConfig": {"defaults": {}, "overrides": []},
    }
    return panel

def timeseries_panel(title, sql, x, y, w=12, h=8, fill=10):
    return {
        "id": next_id(),
        "type": "timeseries",
        "title": title,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [{"datasource": DS, "rawSql": sql, "format": "time_series"}],
        "fieldConfig": {
            "defaults": {
                "custom": {"lineWidth": 2, "fillOpacity": fill, "spanNulls": True}
            }
        },
        "options": {"tooltip": {"mode": "multi"}},
    }

def barchart_panel(title, sql, x, y, w=12, h=8, xField="kategori"):
    """Bar chart — returns horizontal bar chart using overrides to ensure xField works."""
    return {
        "id": next_id(),
        "type": "barchart",
        "title": title,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [{"datasource": DS, "rawSql": sql, "format": "table"}],
        "options": {
            "xField": xField,
            "barRadius": 0.05,
            "groupWidth": 0.7,
            "barAlignment": 0,
            "legend": {"displayMode": "list", "placement": "bottom"},
            "tooltip": {"mode": "single"},
        },
        "fieldConfig": {
            "defaults": {
                "color": {"mode": "palette-classic"},
                "custom": {"fillOpacity": 80, "lineWidth": 1},
            },
        },
    }

def piechart_panel(title, sql, x, y, w=12, h=8):
    return {
        "id": next_id(),
        "type": "piechart",
        "title": title,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [{"datasource": DS, "rawSql": sql, "format": "table"}],
        "options": {
            "pieType": "donut",
            "displayLabels": ["name", "percent"],
            "legend": {"displayMode": "table", "placement": "right", "values": ["value", "percent"]},
            "tooltip": {"mode": "single"},
        },
        "fieldConfig": {
            "defaults": {"color": {"mode": "palette-classic"}},
        },
    }

def bargauge_panel(title, sql, x, y, w=12, h=8, color_mode="palette-classic", display_mode="gradient"):
    """
    Horizontal bar gauge — the most reliable way to show categorical distributions
    from PostgreSQL table format in Grafana 10.
    Each row becomes one labeled bar. First string column = label, first numeric = value.
    """
    return {
        "id": next_id(),
        "type": "bargauge",
        "title": title,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [{"datasource": DS, "rawSql": sql, "format": "table"}],
        "options": {
            "orientation": "horizontal",
            "displayMode": display_mode,
            "showUnfilled": True,
            "reduceOptions": {
                "calcs": ["lastNotNull"],
                "fields": "",
                "values": True,
            },
            "text": {"valueSize": 14},
        },
        "fieldConfig": {
            "defaults": {
                "color": {"mode": color_mode},
                "custom": {"fillOpacity": 80},
                "unit": "short",
                "min": 0,
            },
            "overrides": [],
        },
    }

# ─── Dashboard 1: Batch (Historical) ────────────────────────────────────────

batch_dashboard = {
    "id": None,
    "title": "Gempa Bumi - Batch Historical & ML Clustering",
    "uid": "quake_batch_v2",
    "refresh": "5m",
    "time": {"from": "now-7d", "to": "now"},
    "schemaVersion": 36,
    "panels": [
        # Row 1: KPI Stats (y=0)
        stat_panel(
            "Total Events Batch (7 Hari)",
            "SELECT COUNT(*) as value FROM raw_earthquake_events WHERE event_time >= NOW() - INTERVAL '7 days';",
            0, 0, w=6, h=4, color="blue"
        ),
        stat_panel(
            "Magnitude Maksimum",
            "SELECT ROUND(CAST(MAX(magnitude) AS NUMERIC), 1) as value FROM raw_earthquake_events WHERE event_time >= NOW() - INTERVAL '7 days';",
            6, 0, w=6, h=4, color="orange", decimals=1
        ),
        stat_panel(
            "Anomali Terdeteksi (7 Hari)",
            """SELECT COUNT(*) as value FROM enriched_earthquake_events e
               JOIN raw_earthquake_events r ON e.event_id = r.id
               WHERE e.is_anomaly = true AND r.event_time >= NOW() - INTERVAL '7 days';""",
            12, 0, w=6, h=4, color="red"
        ),
        stat_panel(
            "Total Cluster Ditemukan",
            "SELECT COUNT(DISTINCT cluster_id) as value FROM enriched_earthquake_events WHERE cluster_id >= 0;",
            18, 0, w=6, h=4, color="purple"
        ),

        # Row 2: Geomap + Anomaly Table (y=4)
        geomap_panel(
            "Peta Seismik 7 Hari — Warna per Cluster ML",
            """SELECT
                r.latitude, r.longitude,
                ROUND(CAST(r.magnitude AS NUMERIC),1) AS magnitude,
                r.flynn_region AS wilayah,
                COALESCE(e.cluster_id, -1) AS cluster_id
               FROM raw_earthquake_events r
               LEFT JOIN enriched_earthquake_events e ON r.id = e.event_id
               WHERE r.event_time >= NOW() - INTERVAL '7 days'
               ORDER BY r.event_time DESC;""",
            0, 4, w=14, h=12, color_field="cluster_id"
        ),

        # Anomaly table with clear explanation
        table_panel(
            "Anomali ML — Gempa Tidak Biasa (Isolation Forest)",
            """SELECT
                r.event_time AS waktu,
                ROUND(CAST(r.magnitude AS NUMERIC),1) AS magnitude,
                e.mag_category AS kategori_magnitudo,
                ROUND(CAST(r.depth_km AS NUMERIC),0) AS kedalaman_km,
                e.depth_category AS kategori_kedalaman,
                r.flynn_region AS wilayah,
                e.cluster_id AS cluster,
                ROUND(CAST(e.anomaly_score AS NUMERIC),4) AS skor_anomali,
                ROUND(CAST(e.mag_depth_ratio AS NUMERIC),3) AS rasio_mag_kedalaman
               FROM enriched_earthquake_events e
               JOIN raw_earthquake_events r ON e.event_id = r.id
               WHERE e.is_anomaly = true
               ORDER BY e.anomaly_score ASC LIMIT 25;""",
            14, 4, w=10, h=12
        ),

        # Row 3: Timeseries + Cluster donut (y=16)
        timeseries_panel(
            "Frekuensi Gempa per Jam (7 Hari)",
            """SELECT
                date_trunc('hour', event_time) AS time,
                COUNT(*) AS jumlah_gempa
               FROM raw_earthquake_events
               WHERE $__timeFilter(event_time)
               GROUP BY 1 ORDER BY 1;""",
            0, 16, w=12, h=8
        ),

        bargauge_panel(
            "Distribusi Cluster ML — Tiap Cluster = Zona Seismik Berbeda",
            """SELECT
                'Cluster ' || cluster_id::text AS cluster,
                COUNT(*) AS jumlah_event
               FROM enriched_earthquake_events
               WHERE cluster_id IS NOT NULL AND cluster_id >= 0
               GROUP BY cluster_id
               ORDER BY jumlah_event DESC;""",
            12, 16, w=12, h=8
        ),

        # Row 4: Category distributions as bargauge (most reliable in Grafana 10)
        bargauge_panel(
            "Distribusi Skala Magnitudo — Richter Scale",
            """SELECT
                CASE mag_category
                    WHEN 'minor'    THEN 'Minor    (M < 3.0)'
                    WHEN 'light'    THEN 'Light    (M 3.0-3.9)'
                    WHEN 'moderate' THEN 'Moderate (M 4.0-4.9)'
                    WHEN 'strong'   THEN 'Strong   (M 5.0-5.9)'
                    WHEN 'major'    THEN 'Major    (M 6.0-6.9)'
                    WHEN 'great'    THEN 'Great    (M >= 7.0)'
                    ELSE 'Unknown'
                END AS skala_magnitudo,
                COUNT(*) AS jumlah_event
               FROM enriched_earthquake_events
               WHERE mag_category IS NOT NULL
               GROUP BY mag_category
               ORDER BY CASE mag_category
                   WHEN 'minor' THEN 1 WHEN 'light' THEN 2 WHEN 'moderate' THEN 3
                   WHEN 'strong' THEN 4 WHEN 'major' THEN 5 WHEN 'great' THEN 6 END;""",
            0, 24, w=12, h=8
        ),

        bargauge_panel(
            "Distribusi Kedalaman Hiposenter Gempa",
            """SELECT
                CASE depth_category
                    WHEN 'shallow'      THEN 'Dangkal      (0-70 km)'
                    WHEN 'intermediate' THEN 'Menengah (70-300 km)'
                    WHEN 'deep'         THEN 'Dalam     (> 300 km)'
                    ELSE 'Unknown'
                END AS kedalaman_hiposenter,
                COUNT(*) AS jumlah_event
               FROM enriched_earthquake_events
               WHERE depth_category IS NOT NULL
               GROUP BY depth_category
               ORDER BY CASE depth_category
                   WHEN 'shallow' THEN 1 WHEN 'intermediate' THEN 2 WHEN 'deep' THEN 3 END;""",
            12, 24, w=12, h=8
        ),
    ]
}

# ─── Dashboard 2: Stream (Real-Time) ─────────────────────────────────────────

stream_dashboard = {
    "id": None,
    "title": "Gempa Bumi - Stream Real-Time",
    "uid": "quake_stream_v2",
    "refresh": "10s",
    "time": {"from": "now-24h", "to": "now"},
    "schemaVersion": 36,
    "panels": [
        # Row 1: KPI Stats (y=0)
        stat_panel(
            "Total Event Stream (24 Jam)",
            "SELECT COUNT(*) as value FROM stream_earthquake_events WHERE event_time >= NOW() - INTERVAL '24 hours';",
            0, 0, w=6, h=4, color="red"
        ),
        stat_panel(
            "Magnitude Maks (24 Jam)",
            "SELECT ROUND(CAST(MAX(magnitude) AS NUMERIC),1) as value FROM stream_earthquake_events WHERE event_time >= NOW() - INTERVAL '24 hours';",
            6, 0, w=6, h=4, color="orange", decimals=1
        ),
        # Waktu gempa terakhir — menggunakan epoch ms agar Grafana bisa render sebagai datetime
        {
            "id": next_id(),
            "type": "stat",
            "title": "Gempa Terakhir Diterima",
            "gridPos": {"x": 12, "y": 0, "w": 6, "h": 4},
            "fieldConfig": {
                "defaults": {
                    "color": {"mode": "fixed", "fixedColor": "green"},
                    "unit": "dateTimeAsIso",
                }
            },
            "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "textMode": "auto", "colorMode": "background"},
            "targets": [{
                "datasource": DS,
                # Return as epoch milliseconds so Grafana dateTimeAsIso unit works
                "rawSql": "SELECT EXTRACT(EPOCH FROM MAX(event_time)) * 1000 AS value FROM stream_earthquake_events;",
                "format": "table"
            }]
        },
        stat_panel(
            "Total Semua Event Stream",
            "SELECT COUNT(*) as value FROM stream_earthquake_events;",
            18, 0, w=6, h=4, color="blue"
        ),

        # Row 2: Live Geomap + Table (y=4)
        geomap_panel(
            "LIVE STREAM MAP — 24 Jam Terakhir (Merah = Baru)",
            """SELECT
                latitude, longitude,
                ROUND(CAST(magnitude AS NUMERIC),1) AS magnitude,
                flynn_region AS wilayah,
                event_time AS waktu
               FROM stream_earthquake_events
               WHERE event_time >= NOW() - INTERVAL '24 hours'
               ORDER BY event_time DESC;""",
            0, 4, w=14, h=12, color_fixed="red"
        ),

        table_panel(
            "Live Events Terbaru (Real-Time)",
            """SELECT
                event_time AS waktu,
                ROUND(CAST(magnitude AS NUMERIC),1) AS magnitudo,
                mag_type AS tipe_mag,
                ROUND(CAST(depth_km AS NUMERIC),0) AS kedalaman_km,
                flynn_region AS wilayah
               FROM stream_earthquake_events
               WHERE event_time >= NOW() - INTERVAL '24 hours'
               ORDER BY event_time DESC LIMIT 50;""",
            14, 4, w=10, h=12
        ),

        # Row 3: Frequency timeseries (y=16)
        timeseries_panel(
            "Frekuensi Event Stream per 30 Menit",
            """SELECT
                date_trunc('hour', event_time) +
                    INTERVAL '30 min' * FLOOR(EXTRACT(MINUTE FROM event_time) / 30) AS time,
                COUNT(*) AS jumlah_event
               FROM stream_earthquake_events
               WHERE $__timeFilter(event_time)
               GROUP BY 1 ORDER BY 1;""",
            0, 16, w=14, h=8
        ),

        # Magnitude distribution of stream events
        barchart_panel(
            "Distribusi Magnitudo Stream (24 Jam)",
            """SELECT
                ROUND(CAST(magnitude AS NUMERIC), 1)::text AS magnitudo,
                COUNT(*) AS jumlah
               FROM stream_earthquake_events
               WHERE event_time >= NOW() - INTERVAL '24 hours'
                 AND magnitude IS NOT NULL
               GROUP BY ROUND(CAST(magnitude AS NUMERIC), 1)
               ORDER BY 1;""",
            14, 16, w=10, h=8, xField="magnitudo"
        ),
    ]
}

# ─── Dashboard 3: Pipeline Monitoring ────────────────────────────────────────

monitoring_dashboard = {
    "id": None,
    "title": "Pipeline Monitoring",
    "uid": "monitoring_v2",
    "refresh": "30s",
    "schemaVersion": 36,
    "panels": [
        # Stats row (y=0)
        stat_panel(
            "Pipeline Sukses (24 Jam)",
            "SELECT COUNT(*) as value FROM pipeline_audit_trail WHERE status = 'SUCCESS' AND event_time >= NOW() - INTERVAL '24 hours';",
            0, 0, w=6, h=4, color="green"
        ),
        stat_panel(
            "Pipeline Gagal (24 Jam)",
            "SELECT COUNT(*) as value FROM pipeline_audit_trail WHERE status = 'FAILED' AND event_time >= NOW() - INTERVAL '24 hours';",
            6, 0, w=6, h=4, color="red"
        ),
        stat_panel(
            "Total Data Batch",
            "SELECT COUNT(*) as value FROM raw_earthquake_events;",
            12, 0, w=6, h=4, color="blue"
        ),
        stat_panel(
            "Total Data Stream",
            "SELECT COUNT(*) as value FROM stream_earthquake_events;",
            18, 0, w=6, h=4, color="orange"
        ),

        # Audit trail table (y=4)
        table_panel(
            "Audit Trail Pipeline",
            """SELECT event_time AS waktu, pipeline_name AS pipeline,
                      action AS aksi, status,
                      COALESCE(rows_affected::text, '-') AS baris_diproses,
                      message AS pesan
               FROM pipeline_audit_trail
               WHERE $__timeFilter(event_time)
               ORDER BY event_time DESC LIMIT 100;""",
            0, 4, w=24, h=10
        ),

        # Ingestion rate (y=14)
        timeseries_panel(
            "Baris Terproses per Jam (Batch vs Stream)",
            """SELECT date_trunc('hour', event_time) AS time,
                      pipeline_name,
                      SUM(rows_affected) AS baris
               FROM pipeline_audit_trail
               WHERE action = 'ingest' AND rows_affected IS NOT NULL
                 AND $__timeFilter(event_time)
               GROUP BY 1, 2 ORDER BY 1;""",
            0, 14, w=24, h=8
        ),
    ]
}

# ─── Write files ──────────────────────────────────────────────────────────────

os.makedirs(OUTPUT_DIR, exist_ok=True)

with open(f'{OUTPUT_DIR}/quake_batch.json', 'w', encoding='utf-8') as f:
    json.dump(batch_dashboard, f, indent=2, ensure_ascii=False)

with open(f'{OUTPUT_DIR}/quake_stream.json', 'w', encoding='utf-8') as f:
    json.dump(stream_dashboard, f, indent=2, ensure_ascii=False)

with open(f'{OUTPUT_DIR}/pipeline_monitoring.json', 'w', encoding='utf-8') as f:
    json.dump(monitoring_dashboard, f, indent=2, ensure_ascii=False)

print("[OK] Dashboards generated:")
print(f"  -> {OUTPUT_DIR}/quake_batch.json")
print(f"  -> {OUTPUT_DIR}/quake_stream.json")
print(f"  -> {OUTPUT_DIR}/pipeline_monitoring.json")
