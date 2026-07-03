"""
backfill_ml.py - Re-run ML enrichment on all existing batch and stream events.
                 Run this after retraining to update cluster assignments.
"""
import os
import sys
import logging
import psycopg2

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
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

def main():
    conn = get_db_connection()
    cur = conn.cursor()

    # Process batch events
    logging.info("=== Backfilling BATCH events ===")
    cur.execute("SELECT id, depth_km, magnitude, latitude, longitude FROM raw_earthquake_events;")
    batch_rows = cur.fetchall()
    for i, row in enumerate(batch_rows, 1):
        event = {'id': row[0], 'depth': row[1] or 0, 'mag': row[2] or 0,
                 'lat': row[3] or 0, 'lon': row[4] or 0}
        enriched = enrich_event(event)
        predict_event(enriched)
        if i % 500 == 0:
            logging.info(f"Batch: processed {i}/{len(batch_rows)} records...")

    logging.info(f"Batch backfill done: {len(batch_rows)} records.")

    # Process stream events
    logging.info("=== Backfilling STREAM events ===")
    cur.execute("SELECT id, depth_km, magnitude, latitude, longitude FROM stream_earthquake_events;")
    stream_rows = cur.fetchall()
    for i, row in enumerate(stream_rows, 1):
        event = {'id': row[0], 'depth': row[1] or 0, 'mag': row[2] or 0,
                 'lat': row[3] or 0, 'lon': row[4] or 0}
        enriched = enrich_event(event)
        predict_event(enriched)
        if i % 100 == 0:
            logging.info(f"Stream: processed {i}/{len(stream_rows)} records...")

    logging.info(f"Stream backfill done: {len(stream_rows)} records.")

    total = len(batch_rows) + len(stream_rows)
    logging.info(f"=== Total backfilled: {total} events ===")

    cur.close()
    conn.close()

if __name__ == '__main__':
    main()
