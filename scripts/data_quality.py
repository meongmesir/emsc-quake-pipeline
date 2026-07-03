"""
data_quality.py - Run data quality checks on database tables.
"""
import os
import psycopg2
import logging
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

def run_data_quality_check(table_name: str) -> dict:
    conn = get_db_connection()
    cur = conn.cursor()
    
    try:
        # Get total rows
        cur.execute(f"SELECT COUNT(*) FROM {table_name}")
        total_rows = cur.fetchone()[0]
        
        if table_name == 'raw_earthquake_events':
            checks = {
                'null_latitude': f"SELECT COUNT(*) FROM {table_name} WHERE latitude IS NULL",
                'null_longitude': f"SELECT COUNT(*) FROM {table_name} WHERE longitude IS NULL",
                'null_magnitude': f"SELECT COUNT(*) FROM {table_name} WHERE magnitude IS NULL",
                'null_event_time': f"SELECT COUNT(*) FROM {table_name} WHERE event_time IS NULL",
                'invalid_latitude': f"SELECT COUNT(*) FROM {table_name} WHERE latitude NOT BETWEEN -90 AND 90",
                'invalid_longitude': f"SELECT COUNT(*) FROM {table_name} WHERE longitude NOT BETWEEN -180 AND 180",
                'invalid_magnitude': f"SELECT COUNT(*) FROM {table_name} WHERE magnitude < 0 OR magnitude > 10",
                'invalid_depth': f"SELECT COUNT(*) FROM {table_name} WHERE depth_km < 0 OR depth_km > 800",
                'duplicate_events': f"""
                    SELECT COUNT(*) FROM (
                        SELECT id, COUNT(*) c FROM {table_name} GROUP BY id HAVING COUNT(*) > 1
                    ) t
                """,
                'future_events': f"SELECT COUNT(*) FROM {table_name} WHERE event_time > NOW()"
            }
            
            results = {}
            for check_name, query in checks.items():
                cur.execute(query)
                results[check_name] = cur.fetchone()[0]
                
            null_count_dict = {k: v for k, v in results.items() if k.startswith('null_')}
            type_error_count = sum(v for k, v in results.items() if k.startswith('invalid_') or k == 'future_events')
            duplicate_count = results.get('duplicate_events', 0)
            
            passed = all(v == 0 for v in null_count_dict.values()) and type_error_count == 0 and duplicate_count == 0
            
            # Log to data_quality_log
            cur.execute("""
                INSERT INTO data_quality_log 
                (table_name, total_rows, null_count, type_error_count, duplicate_count, passed, details)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (
                table_name,
                total_rows,
                json.dumps(null_count_dict),
                type_error_count,
                duplicate_count,
                passed,
                json.dumps(results)
            ))
            
            conn.commit()
            
            if not passed:
                raise ValueError(f"Data Quality Check Failed for {table_name}: {results}")
                
            return {'status': 'SUCCESS', 'passed': passed, 'results': results}
        else:
            logging.info(f"No specific checks defined for {table_name}")
            return {'status': 'SKIPPED'}
    except Exception as e:
        logging.error(f"Data quality check failed: {e}")
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()

if __name__ == "__main__":
    print(run_data_quality_check('raw_earthquake_events'))
