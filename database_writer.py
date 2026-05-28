import sqlite3
import pandas as pd
import json
from datetime import datetime
import os
from kafka import KafkaConsumer

class FraudAlertDatabase:
    def __init__(self, db_path='fraud_alerts.db', csv_path='fraud_alerts.csv'):
        self.db_path = db_path
        self.csv_path = csv_path
        self.init_database()
    
    def init_database(self):
        """Initialize SQLite database with alerts table"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fraud_alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp DATETIME,
                card_id TEXT,
                window_start DATETIME,
                window_end DATETIME,
                fail_count INTEGER,
                success_count INTEGER,
                total_amount REAL,
                fraud_score REAL,
                locations TEXT,
                alert_reason TEXT
            )
        ''')
        
        # Create index for faster queries
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_timestamp ON fraud_alerts(timestamp)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_card ON fraud_alerts(card_id)')
        
        conn.commit()
        conn.close()
        print(f"Database initialized: {self.db_path}")
    
    def save_alert(self, alert):
        """Save a single fraud alert to database and CSV"""
        try:
            # Save to SQLite
            conn = sqlite3.connect(self.db_path)
            df = pd.DataFrame([alert])
            df.to_sql('fraud_alerts', conn, if_exists='append', index=False)
            conn.close()
            
            # Append to CSV
            if os.path.exists(self.csv_path):
                df.to_csv(self.csv_path, mode='a', header=False, index=False)
            else:
                df.to_csv(self.csv_path, index=False)
            
            print(f"Alert saved: {alert['card_id']} - ${alert['total_amount']}")
            
        except Exception as e:
            print(f"Error saving alert: {e}")
    
    def get_stats(self):
        """Get statistics from database"""
        conn = sqlite3.connect(self.db_path)
        query = """
            SELECT 
                COUNT(*) as total_alerts,
                COUNT(DISTINCT card_id) as unique_cards,
                SUM(total_amount) as total_loss,
                AVG(fraud_score) as avg_fraud_score,
                MAX(timestamp) as last_alert
            FROM fraud_alerts
            WHERE timestamp >= datetime('now', '-24 hours')
        """
        df = pd.read_sql_query(query, conn)
        conn.close()
        return df.iloc[0].to_dict()
    
    def export_to_excel(self):
        """Export alerts to Excel for reporting"""
        conn = sqlite3.connect(self.db_path)
        df = pd.read_sql_query("SELECT * FROM fraud_alerts ORDER BY timestamp DESC", conn)
        conn.close()
        
        excel_path = f"fraud_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx"
        with pd.ExcelWriter(excel_path, engine='openpyxl') as writer:
            df.to_excel(writer, sheet_name='Fraud Alerts', index=False)
            
            # Add summary sheet
            summary = df.groupby('card_id').agg({
                'total_amount': 'sum',
                'fraud_score': 'mean',
                'timestamp': 'count'
            }).round(2)
            summary.columns = ['Total Loss', 'Avg Fraud Score', 'Alert Count']
            summary.to_excel(writer, sheet_name='Card Summary')
        
        return excel_path

# Main consumer
def consume_and_save():
    """Consume fraud alerts from Kafka and save to database"""
    db = FraudAlertDatabase()
    
    consumer = KafkaConsumer(
        'fraud_alerts',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='latest',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    
    print("Listening for fraud alerts...")
    print(f"Alerts will be saved to: {db.db_path} and {db.csv_path}")
    
    for message in consumer:
        alert = message.value
        alert['timestamp'] = datetime.now().isoformat()
        
        # Add alert reason
        if alert.get('fail_count', 0) >= 3:
            alert['alert_reason'] = 'Multiple failures'
        elif alert.get('total_amount', 0) > 10000:
            alert['alert_reason'] = 'High amount transaction'
        else:
            alert['alert_reason'] = 'Suspicious pattern'
        
        db.save_alert(alert)
        
        # Print stats every 10 alerts
        if message.offset % 10 == 0:
            stats = db.get_stats()
            print(f"\n--- Stats (last 24h) ---")
            print(f"Total alerts: {stats['total_alerts']}")
            print(f"Unique cards: {stats['unique_cards']}")
            print(f"Total loss: ${stats['total_loss']:.2f}")
            print(f"Avg fraud score: {stats['avg_fraud_score']:.2f}\n")

if __name__ == "__main__":
    consume_and_save()