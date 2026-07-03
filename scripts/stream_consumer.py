"""
stream_consumer.py - Consume earthquake events from Kafka.

Events arrive in real-time (milliseconds) via WebSocket → Kafka.
This consumer reads each message immediately (no batch delay),
stores it in stream_earthquake_events, and triggers ML enrichment
on the spot so every new earthquake is enriched within seconds.
"""
import json
import logging
from kafka import KafkaConsumer
import psycopg2
from psycopg2.extras import execute_values
import time
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from enrichment import enrich_event
from ml_predict import predict_event

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv('POSTGRES_HOST', 'postgres'),
        port=os.getenv('POSTGRES_PORT', '5432'),
        dbname=os.environ['POSTGRES_DB'],
        user=os.environ['POSTGRES_USER'],
        password=os.environ['POSTGRES_PASSWORD']
    )

def log_audit(pipeline_name, action, status, message=''):
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO pipeline_audit_trail (pipeline_name, action, status, message)
            VALUES (%s, %s, %s, %s)
        """, (pipeline_name, action, status, message))
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logging.error(f"Audit log error: {e}")

def run_consumer():
    """
    Main consumer loop.
    - Connects to Kafka with 'earliest' offset so no events are skipped on restart
    - Processes each message immediately (max_poll_records=1 for true real-time)
    - Auto-commits offset after each successful DB write
    - Reconnects on DB/Kafka failure automatically
    """
    max_retries = 10
    consumer = None

    for attempt in range(max_retries):
        try:
            consumer = KafkaConsumer(
                'earthquake-events',
                bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092'),
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                group_id='quake-stream-consumer-v3',
                # 'earliest' = never miss events even after restart
                auto_offset_reset='earliest',
                # Commit manually after each message for reliability
                enable_auto_commit=False,
                # Pull 1 message at a time for true real-time processing
                max_poll_records=1,
                # Low poll interval so messages are processed immediately
                max_poll_interval_ms=5000,
                session_timeout_ms=30000,
                request_timeout_ms=40000,
            )
            logging.info("Connected to Kafka. Listening for real-time earthquake events...")
            break
        except Exception as e:
            logging.warning(f"Kafka not ready, retrying ({attempt+1}/{max_retries}): {e}")
            time.sleep(5)

    if not consumer:
        raise RuntimeError("Could not connect to Kafka after max retries")

    conn = None
    events_total = 0
    events_new = 0

    try:
        conn = get_db_connection()
        log_audit('stream_consumer', 'start', 'SUCCESS', 'Consumer started')

        for message in consumer:
            try:
                event = message.value

                # ── Field extraction ──────────────────────────────────────
                # EMSC WebSocket wraps properties differently depending on
                # action type ('create' vs raw push from producer)
                if isinstance(event.get('properties'), dict):
                    props = event['properties']
                    event_id = event.get('id') or event.get('unid')
                    lat = props.get('lat') or props.get('latitude')
                    lon = props.get('lon') or props.get('longitude')
                    depth = props.get('depth')
                    mag = props.get('mag')
                    mag_type = props.get('magtype') or props.get('mag_type', 'ml')
                    region = props.get('flynn_region', 'UNKNOWN')
                    event_time = props.get('time') or props.get('lastupdate')
                else:
                    event_id = event.get('id') or event.get('unid')
                    lat = event.get('lat') or event.get('latitude')
                    lon = event.get('lon') or event.get('longitude')
                    depth = event.get('depth')
                    mag = event.get('mag')
                    mag_type = event.get('magtype') or event.get('mag_type', 'ml')
                    region = event.get('flynn_region', 'UNKNOWN')
                    event_time = event.get('time') or event.get('lastupdate')

                if not event_id:
                    logging.warning(f"Skipping event with no ID: {str(event)[:120]}")
                    consumer.commit()
                    continue

                if lat is None or lon is None or event_time is None:
                    logging.warning(f"Skipping incomplete event {event_id}: lat={lat} lon={lon} time={event_time}")
                    consumer.commit()
                    continue

                # ── DB write ──────────────────────────────────────────────
                cur = conn.cursor()
                cur.execute("""
                    INSERT INTO stream_earthquake_events
                        (id, event_time, latitude, longitude, depth_km, magnitude, mag_type, flynn_region)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        latitude    = EXCLUDED.latitude,
                        longitude   = EXCLUDED.longitude,
                        depth_km    = EXCLUDED.depth_km,
                        magnitude   = EXCLUDED.magnitude,
                        mag_type    = EXCLUDED.mag_type,
                        flynn_region= EXCLUDED.flynn_region;
                """, (event_id, event_time, lat, lon, depth, mag, mag_type, region))

                is_insert = cur.statusmessage.startswith('INSERT')
                conn.commit()
                cur.close()

                # Commit Kafka offset immediately after successful DB write
                consumer.commit()
                events_total += 1

                if is_insert:
                    events_new += 1
                    logging.info(
                        f"[STREAM] NEW  | {event_id} | Mag {mag or '?'} | "
                        f"Depth {depth or '?'} km | {region}"
                    )

                    # ── ML enrichment (inline, real-time) ─────────────────
                    event_for_ml = {
                        'id': event_id,
                        'depth': depth or 0,
                        'mag': mag or 0,
                        'lat': lat,
                        'lon': lon,
                    }
                    enriched = enrich_event(event_for_ml)
                    predict_event(enriched)
                else:
                    logging.debug(
                        f"[STREAM] UPD  | {event_id} | updated in place"
                    )

            except psycopg2.OperationalError as db_err:
                logging.warning(f"DB connection lost ({db_err}), reconnecting...")
                try:
                    conn.close()
                except Exception:
                    pass
                time.sleep(2)
                conn = get_db_connection()
            except Exception as e:
                logging.error(f"Error processing message: {e}", exc_info=True)
                try:
                    conn.rollback()
                except Exception:
                    pass

    except KeyboardInterrupt:
        logging.info("Consumer stopped by user.")
    finally:
        if consumer:
            consumer.close()
        if conn:
            conn.close()
        logging.info(f"Consumer shut down. Total: {events_total}, New: {events_new}")

if __name__ == "__main__":
    run_consumer()
