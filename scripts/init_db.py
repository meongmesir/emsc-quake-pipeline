"""
init_db.py - Initialize PostgreSQL database tables for EMSC Global Earthquake Monitoring.
"""

import os
import psycopg2
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def get_db_connection():
    """Connect to PostgreSQL using environment variables."""
    conn = psycopg2.connect(
        host=os.getenv('POSTGRES_HOST', 'postgres'),
        port=os.getenv('POSTGRES_PORT', '5432'),
        dbname=os.environ['POSTGRES_DB'],
        user=os.environ['POSTGRES_USER'],
        password=os.environ['POSTGRES_PASSWORD']
    )
    conn.autocommit = True
    return conn

def create_tables():
    """Create all required tables idempotently."""
    conn = get_db_connection()
    cur = conn.cursor()

    try:
        # Table 1: raw_earthquake_events
        logging.info("Creating table: raw_earthquake_events")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS raw_earthquake_events (
                id              VARCHAR(64) PRIMARY KEY,
                event_time      TIMESTAMPTZ NOT NULL,
                latitude        DOUBLE PRECISION NOT NULL,
                longitude       DOUBLE PRECISION NOT NULL,
                depth_km        DOUBLE PRECISION,
                magnitude       DOUBLE PRECISION,
                mag_type        VARCHAR(10),
                flynn_region    VARCHAR(255),
                source          VARCHAR(10) NOT NULL CHECK (source IN ('batch', 'stream')),
                ingested_at     TIMESTAMPTZ DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_raw_time ON raw_earthquake_events(event_time);
            CREATE INDEX IF NOT EXISTS idx_raw_source ON raw_earthquake_events(source);
        """)

        # Table 1b: stream_earthquake_events (dedicated stream table, separate from batch)
        logging.info("Creating table: stream_earthquake_events")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS stream_earthquake_events (
                id              VARCHAR(64) PRIMARY KEY,
                event_time      TIMESTAMPTZ NOT NULL,
                latitude        DOUBLE PRECISION NOT NULL,
                longitude       DOUBLE PRECISION NOT NULL,
                depth_km        DOUBLE PRECISION,
                magnitude       DOUBLE PRECISION,
                mag_type        VARCHAR(10),
                flynn_region    VARCHAR(255),
                ingested_at     TIMESTAMPTZ DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_stream_time ON stream_earthquake_events(event_time);
            CREATE INDEX IF NOT EXISTS idx_stream_mag ON stream_earthquake_events(magnitude);
        """)

        # Table 2: enriched_earthquake_events
        logging.info("Creating table: enriched_earthquake_events")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS enriched_earthquake_events (
                id              SERIAL PRIMARY KEY,
                -- event_id references either raw_earthquake_events (batch) OR stream_earthquake_events
                -- FK constraint intentionally removed to support both source tables
                event_id        VARCHAR(64) UNIQUE NOT NULL,
                depth_category  VARCHAR(20) CHECK (depth_category IN ('shallow','intermediate','deep')),
                mag_category    VARCHAR(20) CHECK (mag_category IN ('minor','light','moderate','strong','major','great')),
                mag_depth_ratio DOUBLE PRECISION,
                cluster_id      INTEGER,
                is_anomaly      BOOLEAN DEFAULT FALSE,
                anomaly_score   DOUBLE PRECISION,
                enriched_at     TIMESTAMPTZ DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_enriched_event_id ON enriched_earthquake_events(event_id);
            CREATE INDEX IF NOT EXISTS idx_enriched_cluster ON enriched_earthquake_events(cluster_id);
            CREATE INDEX IF NOT EXISTS idx_enriched_anomaly ON enriched_earthquake_events(is_anomaly);
        """)

        # Table 3: ml_model_registry
        logging.info("Creating table: ml_model_registry")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS ml_model_registry (
                model_id        SERIAL PRIMARY KEY,
                model_type      VARCHAR(20) NOT NULL,
                trained_at      TIMESTAMPTZ DEFAULT NOW(),
                n_samples       INTEGER,
                params          JSONB,
                model_path      VARCHAR(255),
                notes           TEXT
            );
        """)

        # Table 4: data_quality_log
        logging.info("Creating table: data_quality_log")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS data_quality_log (
                id              SERIAL PRIMARY KEY,
                checked_at      TIMESTAMPTZ DEFAULT NOW(),
                table_name      VARCHAR(64),
                total_rows      INTEGER,
                null_count      JSONB,
                type_error_count INTEGER,
                duplicate_count INTEGER,
                passed          BOOLEAN,
                details         TEXT
            );
        """)

        # Table 5: pipeline_audit_trail
        logging.info("Creating table: pipeline_audit_trail")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS pipeline_audit_trail (
                id              SERIAL PRIMARY KEY,
                event_time      TIMESTAMPTZ DEFAULT NOW(),
                pipeline_name   VARCHAR(64),
                action          VARCHAR(64),
                status          VARCHAR(20),
                rows_affected   INTEGER,
                message         TEXT,
                operator        VARCHAR(64) DEFAULT 'airflow'
            );
        """)

        # Table 6: table_metadata
        logging.info("Creating table: table_metadata")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS table_metadata (
                table_name      VARCHAR(64) PRIMARY KEY,
                owner           VARCHAR(64),
                description     TEXT,
                created_at      TIMESTAMPTZ DEFAULT NOW(),
                updated_at      TIMESTAMPTZ DEFAULT NOW(),
                tags            JSONB
            );

            INSERT INTO table_metadata VALUES
            ('raw_earthquake_events','data_engineer','Raw events dari EMSC batch dan stream',NOW(),NOW(),'["raw","seismic","emsc"]'),
            ('enriched_earthquake_events','data_engineer','Events setelah enrichment fitur dan clustering ML',NOW(),NOW(),'["enriched","ml","clustering"]'),
            ('ml_model_registry','ml_engineer','Registry model ML yang sudah dilatih',NOW(),NOW(),'["ml","registry","audit"]'),
            ('data_quality_log','data_engineer','Log hasil pengecekan data quality harian',NOW(),NOW(),'["quality","monitoring"]'),
            ('pipeline_audit_trail','data_engineer','Audit trail setiap aksi pipeline',NOW(),NOW(),'["audit","compliance"]')
            ON CONFLICT DO NOTHING;
        """)

        logging.info("Database initialization completed successfully.")
    except Exception as e:
        logging.error(f"Error initializing database: {e}")
        raise
    finally:
        cur.close()
        conn.close()

if __name__ == "__main__":
    create_tables()
