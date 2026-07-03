import websocket
import json

ws = websocket.create_connection("wss://www.seismicportal.eu/standing_order/websocket")
print("Connected, waiting for message...")
ws.settimeout(10)
try:
    msg = ws.recv()
    print("Received:", msg)
except Exception as e:
    print("Exception:", e)
