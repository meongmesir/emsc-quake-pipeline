import urllib.request
import json
import time

KIBANA_URL = "http://localhost:5601"

def create_data_view():
    url = f"{KIBANA_URL}/api/data_views/data_view"
    headers = {
        "Content-Type": "application/json",
        "kbn-xsrf": "true"
    }
    payload = {
        "data_view": {
            "title": "filebeat-*",
            "name": "Airflow & Pipeline Logs",
            "timeFieldName": "@timestamp"
        }
    }
    
    req = urllib.request.Request(url, data=json.dumps(payload).encode(), headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req) as response:
            print("Successfully created Kibana Data View (filebeat-*)")
            print(response.read().decode())
    except urllib.error.HTTPError as e:
        if e.code == 409:
            print("Data view already exists.")
        else:
            print(f"Error {e.code}: {e.read().decode()}")

if __name__ == "__main__":
    print("Waiting for Kibana to be ready...")
    for _ in range(10):
        try:
            req = urllib.request.Request(f"{KIBANA_URL}/api/status")
            with urllib.request.urlopen(req) as response:
                if response.getcode() == 200:
                    break
        except:
            pass
        time.sleep(2)
        
    create_data_view()
