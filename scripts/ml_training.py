"""
ml_training.py - Train DBSCAN (via KNN proxy) and Isolation Forest models
                 using spatial + seismic features for earthquake clustering.
"""
import os
import psycopg2
import pandas as pd
import numpy as np
import logging
from sklearn.preprocessing import StandardScaler
from sklearn.cluster import DBSCAN
from sklearn.ensemble import IsolationForest
from sklearn.neighbors import KNeighborsClassifier
import joblib
import json

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv('POSTGRES_HOST', 'postgres'),
        port=os.getenv('POSTGRES_PORT', '5432'),
        dbname=os.environ['POSTGRES_DB'],
        user=os.environ['POSTGRES_USER'],
        password=os.environ['POSTGRES_PASSWORD']
    )

def run_training():
    conn = get_db_connection()
    try:
        # Fetch batch data — use raw_earthquake_events (batch source of truth)
        query = """
            SELECT id, depth_km, magnitude, latitude, longitude
            FROM raw_earthquake_events
            WHERE depth_km IS NOT NULL
              AND magnitude IS NOT NULL
              AND latitude IS NOT NULL
              AND longitude IS NOT NULL
            ORDER BY event_time DESC
            LIMIT 3000
        """
        df = pd.read_sql(query, conn)
        n_samples = len(df)

        if n_samples < 100:
            logging.warning(f"Only {n_samples} samples available. Need at least 100.")
            return {'status': 'FAILED', 'reason': 'insufficient_data'}

        logging.info(f"Training on {n_samples} samples.")

        # Feature Engineering
        depth = df['depth_km'].fillna(0)
        mag = df['magnitude'].fillna(0)
        denominator = depth + 10.0
        denominator = denominator.replace(0, 0.1)
        df['mag_depth_ratio'] = mag / denominator

        # Include spatial features (lat/lon) normalized — this gives geographically
        # meaningful clusters (Pacific Ring of Fire, Mid-Atlantic, etc.)
        features = df[['depth_km', 'magnitude', 'mag_depth_ratio', 'latitude', 'longitude']]

        # Scale all features uniformly
        scaler = StandardScaler()
        X_scaled = scaler.fit_transform(features)

        # DBSCAN — eps=0.3 gives ~5-15 meaningful clusters from global seismic data
        # min_samples=8 prevents noise points from dominating
        eps = 0.3
        min_samples = 8
        dbscan = DBSCAN(eps=eps, min_samples=min_samples)
        labels = dbscan.fit_predict(X_scaled)
        df['cluster_id'] = labels

        n_clusters = len(set(labels)) - (1 if -1 in labels else 0)
        n_noise = np.sum(labels == -1)
        logging.info(f"DBSCAN found {n_clusters} clusters, {n_noise} noise points ({n_noise/n_samples*100:.1f}%)")

        # Train KNN classifier on DBSCAN core samples to allow new-point prediction
        # Use all labelled points (not just core) to ensure better coverage
        mask_labelled = labels != -1
        X_labelled = X_scaled[mask_labelled]
        y_labelled = labels[mask_labelled]

        if len(y_labelled) > 0:
            knn = KNeighborsClassifier(n_neighbors=3, metric='euclidean')
            knn.fit(X_labelled, y_labelled)
        else:
            logging.warning("No labelled samples from DBSCAN! Using all data as single cluster.")
            labels_fallback = np.zeros(n_samples, dtype=int)
            knn = KNeighborsClassifier(n_neighbors=1)
            knn.fit(X_scaled, labels_fallback)

        # Train Isolation Forest for anomaly detection
        # contamination=0.05 means ~5% of data expected to be anomalous
        iforest = IsolationForest(contamination=0.05, n_estimators=100, random_state=42)
        iforest.fit(X_scaled)

        # Save models
        model_dir = '/opt/airflow/models'
        os.makedirs(model_dir, exist_ok=True)

        joblib.dump(scaler, os.path.join(model_dir, 'scaler.pkl'))
        joblib.dump(knn, os.path.join(model_dir, 'dbscan_knn.pkl'))
        joblib.dump(iforest, os.path.join(model_dir, 'iforest.pkl'))

        logging.info(f"Models saved to {model_dir}")

        # Log to registry and audit trail
        cur = conn.cursor()
        params = json.dumps({
            'eps': eps,
            'min_samples': min_samples,
            'contamination': 0.05,
            'features': ['depth_km', 'magnitude', 'mag_depth_ratio', 'latitude', 'longitude'],
            'n_clusters': n_clusters,
            'n_noise_pct': round(n_noise / n_samples * 100, 2),
        })
        cur.execute("""
            INSERT INTO ml_model_registry (model_type, n_samples, params, model_path)
            VALUES (%s, %s, %s, %s)
        """, ('DBSCAN_IFOREST_v2', n_samples, params, model_dir))

        cur.execute("""
            INSERT INTO pipeline_audit_trail (pipeline_name, action, status, message)
            VALUES (%s, %s, %s, %s)
        """, ('ml_training', 'train', 'SUCCESS',
              f'Trained on {n_samples} samples. {n_clusters} clusters, {n_noise} noise pts'))

        conn.commit()
        cur.close()

        return {
            'status': 'SUCCESS',
            'n_samples': n_samples,
            'n_clusters': n_clusters,
            'n_noise': n_noise,
        }
    except Exception as e:
        logging.error(f"Training failed: {e}", exc_info=True)
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()

if __name__ == "__main__":
    result = run_training()
    print(result)
