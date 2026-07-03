"""
ml_predict.py - Assign cluster and anomaly score to a new earthquake event.
               Supports events from both batch (raw_earthquake_events) and
               stream (stream_earthquake_events) tables.
"""
import os
import psycopg2
import logging
import joblib
import pandas as pd

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv('POSTGRES_HOST', 'postgres'),
        port=os.getenv('POSTGRES_PORT', '5432'),
        dbname=os.environ['POSTGRES_DB'],
        user=os.environ['POSTGRES_USER'],
        password=os.environ['POSTGRES_PASSWORD']
    )

def predict_event(enriched_event: dict):
    """
    Run ML prediction for one enriched event and upsert into enriched_earthquake_events.
    enriched_event must have: id, depth, mag, depth_category, mag_category, mag_depth_ratio.
    Optionally: lat, lon (defaults to 0 if absent).
    """
    model_dir = '/opt/airflow/models'
    scaler_path = os.path.join(model_dir, 'scaler.pkl')
    knn_path = os.path.join(model_dir, 'dbscan_knn.pkl')
    iforest_path = os.path.join(model_dir, 'iforest.pkl')

    conn = get_db_connection()
    cur = conn.cursor()

    try:
        # Load models if they exist
        if not (os.path.exists(scaler_path) and os.path.exists(knn_path) and os.path.exists(iforest_path)):
            logging.warning("ML models not found — inserting event without ML predictions.")
            cluster_id = -1
            is_anomaly = False
            anomaly_score = 0.0
        else:
            scaler = joblib.load(scaler_path)
            knn = joblib.load(knn_path)
            iforest = joblib.load(iforest_path)

            depth = float(enriched_event.get('depth', 0) or 0)
            mag = float(enriched_event.get('mag', 0) or 0)
            lat = float(enriched_event.get('lat', 0) or 0)
            lon = float(enriched_event.get('lon', 0) or 0)
            ratio = float(enriched_event.get('mag_depth_ratio', mag / (depth + 10.0)))

            df = pd.DataFrame(
                [[depth, mag, ratio, lat, lon]],
                columns=['depth_km', 'magnitude', 'mag_depth_ratio', 'latitude', 'longitude']
            )
            X_scaled = scaler.transform(df)

            cluster_id = int(knn.predict(X_scaled)[0])
            if_pred = iforest.predict(X_scaled)[0]
            is_anomaly = bool(if_pred == -1)
            anomaly_score = float(iforest.decision_function(X_scaled)[0])

        event_id_val = enriched_event.get('id') or enriched_event.get('unid')

        cur.execute("""
            INSERT INTO enriched_earthquake_events
            (event_id, depth_category, mag_category, mag_depth_ratio, cluster_id, is_anomaly, anomaly_score)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO UPDATE SET
                depth_category = EXCLUDED.depth_category,
                mag_category = EXCLUDED.mag_category,
                mag_depth_ratio = EXCLUDED.mag_depth_ratio,
                cluster_id = EXCLUDED.cluster_id,
                is_anomaly = EXCLUDED.is_anomaly,
                anomaly_score = EXCLUDED.anomaly_score,
                enriched_at = NOW();
        """, (
            event_id_val,
            enriched_event.get('depth_category', 'shallow'),
            enriched_event.get('mag_category', 'minor'),
            enriched_event.get('mag_depth_ratio', 0.0),
            cluster_id,
            is_anomaly,
            anomaly_score
        ))

        conn.commit()
    except Exception as e:
        logging.error(f"Prediction failed for event {enriched_event.get('id')}: {e}", exc_info=True)
        conn.rollback()
    finally:
        cur.close()
        conn.close()
