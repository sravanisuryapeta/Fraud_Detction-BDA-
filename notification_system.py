import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import requests
import json
from datetime import datetime
from kafka import KafkaConsumer
import threading
from collections import deque

class AlertNotifier:
    def __init__(self):
        # Email configuration (set your credentials)
        self.email_enabled = False
        self.slack_enabled = False
        
        # Rate limiting
        self.last_alert_time = {}
        self.rate_limit_seconds = 60
        
        # Load config from file if exists
        self.load_config()
    
    def load_config(self):
        """Load notification config from JSON file"""
        try:
            with open('alerts_config.json', 'r') as f:
                config = json.load(f)
                self.email_config = config.get('email', {})
                self.slack_webhook = config.get('slack_webhook', '')
                self.email_enabled = bool(self.email_config.get('enabled', False))
                self.slack_enabled = bool(self.slack_webhook)
        except FileNotFoundError:
            print("No config file found. Create alerts_config.json to enable notifications.")
    
    def send_email_alert(self, alert):
        """Send fraud alert via email"""
        if not self.email_enabled:
            return
        
        try:
            msg = MIMEMultipart()
            msg['From'] = self.email_config.get('from_email')
            msg['To'] = self.email_config.get('to_email')
            msg['Subject'] = f"🚨 FRAUD ALERT: {alert['card_id']} - ${alert['total_amount']}"
            
            body = f"""
            <html>
            <body>
                <h2 style="color: red;">⚠️ Fraud Alert Detected!</h2>
                <table border="1" cellpadding="5">
                    <tr><th>Card ID</th><td>{alert['card_id']}</td></tr>
                    <tr><th>Amount</th><td>${alert['total_amount']}</td></tr>
                    <tr><th>Failures</th><td>{alert.get('fail_count', 0)}</td></tr>
                    <tr><th>Fraud Score</th><td>{alert['fraud_score']:.1%}</td></tr>
                    <tr><th>Location(s)</th><td>{alert.get('locations', 'Unknown')}</td></tr>
                    <tr><th>Time</th><td>{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</td></tr>
                </table>
                <p>Please investigate immediately.</p>
            </body>
            </html>
            """
            
            msg.attach(MIMEText(body, 'html'))
            
            server = smtplib.SMTP(self.email_config.get('smtp_server', 'smtp.gmail.com'), 587)
            server.starttls()
            server.login(self.email_config.get('username'), self.email_config.get('password'))
            server.send_message(msg)
            server.quit()
            
            print(f"Email alert sent for card {alert['card_id']}")
            
        except Exception as e:
            print(f"Failed to send email: {e}")
    
    def send_slack_alert(self, alert):
        """Send fraud alert to Slack"""
        if not self.slack_enabled:
            return
        
        try:
            # Determine emoji based on fraud score
            if alert['fraud_score'] > 0.8:
                emoji = "🔴"
                priority = "CRITICAL"
            elif alert['fraud_score'] > 0.6:
                emoji = "🟠"
                priority = "HIGH"
            else:
                emoji = "🟡"
                priority = "MEDIUM"
            
            slack_message = {
                "attachments": [
                    {
                        "color": "danger" if alert['fraud_score'] > 0.7 else "warning",
                        "title": f"{emoji} Fraud Alert - {priority} Priority",
                        "fields": [
                            {
                                "title": "Card ID",
                                "value": alert['card_id'],
                                "short": True
                            },
                            {
                                "title": "Amount",
                                "value": f"${alert['total_amount']:,.2f}",
                                "short": True
                            },
                            {
                                "title": "Fraud Score",
                                "value": f"{alert['fraud_score']:.1%}",
                                "short": True
                            },
                            {
                                "title": "Failures/Successes",
                                "value": f"{alert.get('fail_count', 0)} / {alert.get('success_count', 0)}",
                                "short": True
                            },
                            {
                                "title": "Locations",
                                "value": alert.get('locations', 'Unknown'),
                                "short": False
                            }
                        ],
                        "footer": "Real-time Fraud Detection System",
                        "ts": int(datetime.now().timestamp())
                    }
                ]
            }
            
            response = requests.post(self.slack_webhook, json=slack_message)
            
            if response.status_code == 200:
                print(f"Slack alert sent for card {alert['card_id']}")
            else:
                print(f"Slack API error: {response.status_code}")
                
        except Exception as e:
            print(f"Failed to send Slack alert: {e}")
    
    def should_send_alert(self, card_id):
        """Rate limit alerts per card"""
        now = datetime.now().timestamp()
        last_time = self.last_alert_time.get(card_id, 0)
        
        if now - last_time > self.rate_limit_seconds:
            self.last_alert_time[card_id] = now
            return True
        return False
    
    def process_alert(self, alert):
        """Process and send alert through configured channels"""
        if self.should_send_alert(alert['card_id']):
            self.send_email_alert(alert)
            self.send_slack_alert(alert)
            return True
        return False

# Create config file template
def create_config_template():
    """Create a sample configuration file"""
    config = {
        "email": {
            "enabled": False,
            "from_email": "your_email@gmail.com",
            "to_email": "alert_recipient@example.com",
            "smtp_server": "smtp.gmail.com",
            "username": "your_email@gmail.com",
            "password": "your_app_password"
        },
        "slack_webhook": "https://hooks.slack.com/services/your/webhook/url"
    }
    
    with open('alerts_config.json', 'w') as f:
        json.dump(config, f, indent=4)
    
    print("Created alerts_config.json - Please update with your credentials")

# Main consumer
def run_notification_system():
    """Main function to listen for alerts and send notifications"""
    notifier = AlertNotifier()
    
    consumer = KafkaConsumer(
        'fraud_alerts',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='latest',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    
    print("Notification system started...")
    print(f"Email alerts: {'ENABLED' if notifier.email_enabled else 'DISABLED'}")
    print(f"Slack alerts: {'ENABLED' if notifier.slack_enabled else 'DISABLED'}")
    print("Waiting for fraud alerts...\n")
    
    for message in consumer:
        alert = message.value
        alert['timestamp'] = datetime.now().isoformat()
        
        sent = notifier.process_alert(alert)
        
        if sent:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Alert sent for {alert['card_id']} - Score: {alert['fraud_score']:.1%}")

if __name__ == "__main__":
    # Create config template if it doesn't exist
    import os
    if not os.path.exists('alerts_config.json'):
        create_config_template()
        print("\n⚠️ Please edit alerts_config.json with your email/Slack credentials before running!")
    else:
        run_notification_system()