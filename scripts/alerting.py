"""
alerting.py - Send alerts on DAG failures to Email, Telegram, and WhatsApp (Apprise).
"""
import os
import smtplib
from email.mime.text import MIMEText
import logging
import requests

def send_email_alert(dag_id: str, task_id: str, error_msg: str):
    try:
        sender = os.environ.get('ALERT_EMAIL_FROM')
        recipient = os.environ.get('ALERT_EMAIL_TO')
        host = os.environ.get('SMTP_HOST')
        port = int(os.environ.get('SMTP_PORT', 587))
        user = os.environ.get('SMTP_USER')
        pwd = os.environ.get('SMTP_PASSWORD')

        if not all([sender, recipient, host, user, pwd]):
            logging.warning("Email alerting not fully configured. Skipping.")
            return

        msg = MIMEText(f"DAG: {dag_id}\nTask: {task_id}\nError: {error_msg}")
        msg['Subject'] = f"Airflow Alert: {dag_id} Failed"
        msg['From'] = sender
        msg['To'] = recipient

        with smtplib.SMTP(host, port) as server:
            server.starttls()
            server.login(user, pwd)
            server.send_message(msg)
        logging.info("Email alert sent.")
    except Exception as e:
        logging.error(f"Failed to send email alert: {e}")

def send_telegram_alert(dag_id: str, task_id: str, error_msg: str):
    try:
        token = os.environ.get('TELEGRAM_BOT_TOKEN')
        chat_id = os.environ.get('TELEGRAM_CHAT_ID')

        if not token or not chat_id:
            logging.warning("Telegram alerting not configured. Skipping.")
            return

        text = f"🚨 *Airflow Alert* 🚨\n*DAG*: {dag_id}\n*Task*: {task_id}\n*Error*: `{error_msg}`"
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        payload = {'chat_id': chat_id, 'text': text, 'parse_mode': 'Markdown'}
        requests.post(url, json=payload, timeout=10)
        logging.info("Telegram alert sent.")
    except Exception as e:
        logging.error(f"Failed to send Telegram alert: {e}")

def send_whatsapp_alert(dag_id: str, task_id: str, error_msg: str):
    """Kirim WA via CallMeBot API (free without Twilio)."""
    try:
        phone = os.environ.get('CALLMEBOT_PHONE')
        apikey = os.environ.get('CALLMEBOT_APIKEY')
        
        if not phone or not apikey:
            logging.warning("WhatsApp (CallMeBot) alerting not configured. Skipping.")
            return

        text = f"Airflow Alert! DAG: {dag_id}, Task: {task_id}, Error: {error_msg}"
        url = f"https://api.callmebot.com/whatsapp.php?phone={phone}&text={text}&apikey={apikey}"
        requests.get(url, timeout=10)
        logging.info("WhatsApp alert sent.")
    except Exception as e:
        logging.error(f"Failed to send WhatsApp alert: {e}")

def on_failure_callback(context):
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    error_msg = str(context.get('exception', 'Unknown error'))
    
    logging.info(f"Triggering alerts for {dag_id}.{task_id}")
    send_email_alert(dag_id, task_id, error_msg)
    send_telegram_alert(dag_id, task_id, error_msg)
    send_whatsapp_alert(dag_id, task_id, error_msg)
