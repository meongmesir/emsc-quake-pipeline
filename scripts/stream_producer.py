"""
stream_producer.py - Consume websocket events from EMSC and push to Kafka.
"""
import websocket
import json
import logging
from kafka import KafkaProducer
import time
import os
import re

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def mask_pii(text: str) -> str:
    if not text:
        return text
    return re.sub(r'\b\d+\s*km\b', '** km', text, flags=re.IGNORECASE)

def get_kafka_producer():
    max_retries = 10
    for attempt in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092'),
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            return producer
        except Exception as e:
            logging.warning(f"Kafka not ready, retrying ({attempt+1}/{max_retries})...")
            time.sleep(5)
    raise Exception("Could not connect to Kafka")

producer = None

def on_message(ws, message):
    try:
        data = json.loads(message)
        if data.get('action') == 'create' and 'data' in data:
            event = data['data']['properties']
            event['id'] = data['data']['id']
            producer.send('earthquake-events', value=event)
            masked_region = mask_pii(event.get('flynn_region'))
            logging.info(f"Produced event {event['id']} at {masked_region}, mag {event.get('mag')}")
    except Exception as e:
        logging.error(f"Error processing message: {e}")

def on_error(ws, error):
    logging.error(f"WebSocket Error: {error}")

def on_close(ws, close_status_code, close_msg):
    logging.warning("WebSocket connection closed")

def on_open(ws):
    logging.info("Connected to EMSC WebSocket")

def run_producer():
    global producer
    producer = get_kafka_producer()
    ws_url = "wss://www.seismicportal.eu/standing_order/websocket"
    
    while True:
        try:
            ws = websocket.WebSocketApp(ws_url,
                                      on_open=on_open,
                                      on_message=on_message,
                                      on_error=on_error,
                                      on_close=on_close)
            ws.run_forever()
        except Exception as e:
            logging.error(f"WebSocket app crashed: {e}")
        
        logging.info("Reconnecting in 5 seconds...")
        time.sleep(5)

if __name__ == "__main__":
    run_producer()
