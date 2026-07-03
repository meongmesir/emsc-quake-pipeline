"""
batch_ingest.py - Fetch historical earthquake data from EMSC API.
"""

import os
import requests
import psycopg2
import logging
import json
import re
from datetime import datetime, timedelta
import time
from enrichment import enrich_event
from ml_predict import predict_event

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv('POSTGRES_HOST', 'postgres'),
        port=os.getenv('POSTGRES_PORT', '5432'),
        dbname=os.environ['POSTGRES_DB'],
        user=os.environ['POSTGRES_USER'],
        password=os.environ['POSTGRES_PASSWORD']
    )

def mask_pii(text: str) -> str:
    """Mask specific parts of the region name for log output (PII compliance)."""
    if not text:
        return text
    # Mask numbers and km, e.g., "12 km NE of Jakarta" -> "** km ** of Jakarta"
    masked = re.sub(r'\b\d+\s*km\b', '** km', text, flags=re.IGNORECASE)
    # This is a basic masking for demonstration of PII compliance
    return masked

def run_batch_ingest(start_date: str, end_date: str) -> dict:
    """
    Fetch data from FDSN API for a date range and insert into DB.
    """
    start_time_exec = time.time()
    url = "https://www.seismicportal.eu/fdsnws/event/1/query"
    params = {
        'format': 'json',
        'limit': 1000,
        'minmagnitude': 1.0,
        'starttime': start_date,
        'endtime': end_date
    }

    logging.info(f"Fetching batch data from {start_date} to {end_date}")
    
    # Retry logic
    max_retries = 3
    data = None
    for attempt in range(max_retries):
        try:
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()
            break
        except Exception as e:
            logging.warning(f"Attempt {attempt + 1} failed: {e}")
            if attempt == max_retries - 1:
                logging.error("Max retries reached. Failing.")
                raise
            time.sleep(5)
            
    features = data.get('features', [])
    rows_fetched = len(features)
    rows_inserted = 0
    rows_skipped = 0
    
    conn = get_db_connection()
    cur = conn.cursor()
    
    try:
        for feature in features:
            props = feature['properties']
            event_id = feature['id']
            event_time = props['time']
            lat = props['lat']
            lon = props['lon']
            depth = props['depth']
            mag = props['mag']
            mag_type = props['magtype']
            region = props['flynn_region']
            
            # Mask region for logging
            masked_region = mask_pii(region)
            logging.debug(f"Processing event {event_id} at {masked_region}")

            cur.execute("""
                INSERT INTO raw_earthquake_events 
                (id, event_time, latitude, longitude, depth_km, magnitude, mag_type, flynn_region, source)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'batch')
                ON CONFLICT (id) DO UPDATE SET
                    latitude = EXCLUDED.latitude,
                    longitude = EXCLUDED.longitude,
                    depth_km = EXCLUDED.depth_km,
                    magnitude = EXCLUDED.magnitude,
                    mag_type = EXCLUDED.mag_type,
                    flynn_region = EXCLUDED.flynn_region;
            """, (event_id, event_time, lat, lon, depth, mag, mag_type, region))
            
            if cur.rowcount > 0:
                rows_inserted += 1
                
                # Enrich and Predict ML
                event_dict = {
                    'id': event_id,
                    'depth': depth,
                    'mag': mag
                }
                enriched = enrich_event(event_dict)
                predict_event(enriched)
            else:
                rows_skipped += 1
                
        conn.commit()
        status = 'SUCCESS'
        msg = f"Fetched {rows_fetched}, Inserted {rows_inserted}, Skipped {rows_skipped}"
    except Exception as e:
        conn.rollback()
        status = 'FAILED'
        msg = str(e)
        logging.error(f"DB Error: {e}")
        raise
    finally:
        duration_sec = time.time() - start_time_exec
        # Log to audit trail
        cur.execute("""
            INSERT INTO pipeline_audit_trail 
            (pipeline_name, action, status, rows_affected, message)
            VALUES (%s, %s, %s, %s, %s)
        """, ('batch_ingest', 'ingest', status, rows_inserted, msg))
        conn.commit()
        cur.close()
        conn.close()

    return {
        'rows_fetched': rows_fetched,
        'rows_inserted': rows_inserted,
        'rows_skipped': rows_skipped,
        'duration_sec': round(duration_sec, 2)
    }

if __name__ == "__main__":
    # Test run
    today = datetime.utcnow()
    start = (today - timedelta(days=1)).strftime('%Y-%m-%dT00:00:00')
    end = today.strftime('%Y-%m-%dT00:00:00')
    result = run_batch_ingest(start, end)
    print(result)
