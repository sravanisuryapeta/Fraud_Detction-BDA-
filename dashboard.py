"""
COMPLETE WORKING FRAUD DETECTION DASHBOARD
Shows REAL-TIME data with alerts
"""

import streamlit as st
import pandas as pd
import random
import time
from datetime import datetime
from collections import deque
import threading
import plotly.graph_objects as go
import plotly.express as px

# ============================================
# FRAUD DETECTION ENGINE
# ============================================

class RealTimeFraudDetector:
    def __init__(self):
        self.card_history = {}
        self.alerts = deque(maxlen=50)
        self.transactions = deque(maxlen=100)
        self.stats = {
            'total_transactions': 0,
            'total_fraud': 0,
            'total_amount': 0,
            'start_time': datetime.now()
        }
        
    def process_transaction(self, transaction):
        """Process transaction and detect fraud"""
        self.stats['total_transactions'] += 1
        self.stats['total_amount'] += transaction['amount']
        self.transactions.appendleft(transaction)
        
        card_id = transaction['card_id']
        current_time = time.time()
        
        # Initialize card history
        if card_id not in self.card_history:
            self.card_history[card_id] = {
                'failures': [],
                'successes': [],
                'amounts': [],
                'last_transaction': current_time
            }
        
        history = self.card_history[card_id]
        
        # Check for failures in last 60 seconds
        recent_failures = [t for t in history['failures'] if current_time - t < 60]
        
        # Fraud detection logic
        fraud_score = 0
        fraud_reasons = []
        
        # Rule 1: Multiple failures in short time
        if len(recent_failures) >= 2:
            fraud_score += 0.4
            fraud_reasons.append(f"2+ failures in 60 seconds")
        
        # Rule 2: High amount
        if transaction['amount'] > 5000:
            fraud_score += 0.3
            fraud_reasons.append(f"High amount: ${transaction['amount']:,.0f}")
        
        # Rule 3: Unusual velocity
        time_since_last = current_time - history['last_transaction']
        if time_since_last < 5 and len(recent_failures) > 0:
            fraud_score += 0.2
            fraud_reasons.append("Very rapid transaction")
        
        # Rule 4: Large amount after failures
        if transaction['amount'] > 1000 and len(recent_failures) > 0:
            fraud_score += 0.2
            fraud_reasons.append("Large amount after failures")
        
        # Update history
        if transaction['status'] == 'fail':
            history['failures'].append(current_time)
        else:
            history['successes'].append(current_time)
        
        history['amounts'].append(transaction['amount'])
        history['last_transaction'] = current_time
        
        # Clean old data (keep last 10 minutes)
        history['failures'] = [t for t in history['failures'] if current_time - t < 600]
        history['successes'] = [t for t in history['successes'] if current_time - t < 600]
        
        # Create alert if fraud detected
        if fraud_score >= 0.5:
            fraud_score = min(fraud_score, 0.99)
            alert = {
                'timestamp': datetime.now(),
                'card_id': card_id,
                'amount': transaction['amount'],
                'fraud_score': fraud_score,
                'reasons': ', '.join(fraud_reasons),
                'location': transaction['location'],
                'merchant': transaction['merchant']
            }
            self.alerts.appendleft(alert)
            self.stats['total_fraud'] += 1
            return alert
        
        return None

# ============================================
# TRANSACTION GENERATOR
# ============================================

def generate_transactions(detector):
    """Generate realistic transaction stream"""
    
    cards = [f"CARD_{i:04d}" for i in range(1, 16)]
    locations = ['NY', 'CA', 'TX', 'FL', 'IL', 'PA', 'OH', 'GA', 'NC', 'MI']
    merchants = ['Amazon', 'Walmart', 'Target', 'Best Buy', 'Starbucks', 
                 'Apple', 'Nike', 'Home Depot', 'Costco', 'Walgreens']
    
    print("🚀 Transaction generator started...")
    
    while True:
        card = random.choice(cards)
        amount = random.uniform(10, 5000)
        location = random.choice(locations)
        merchant = random.choice(merchants)
        
        # Create fraud pattern (20% chance)
        is_fraud_pattern = random.random() < 0.2
        
        if is_fraud_pattern:
            # Send 2 failures quickly
            for i in range(2):
                trans = {
                    'card_id': card,
                    'amount': random.uniform(10, 200),
                    'location': location,
                    'merchant': merchant,
                    'status': 'fail',
                    'timestamp': datetime.now(),
                    'is_fraud_pattern': True
                }
                detector.process_transaction(trans)
                time.sleep(0.3)
            
            # Send large success
            large_amount = random.uniform(8000, 20000)
            trans = {
                'card_id': card,
                'amount': large_amount,
                'location': location,
                'merchant': 'LUXURY STORE',
                'status': 'success',
                'timestamp': datetime.now(),
                'is_fraud_pattern': True
            }
            alert = detector.process_transaction(trans)
            if alert:
                print(f"🚨 FRAUD ALERT: {card} - ${large_amount:,.2f}")
        
        else:
            # Normal transaction
            status = 'success' if random.random() < 0.85 else 'fail'
            trans = {
                'card_id': card,
                'amount': amount,
                'location': location,
                'merchant': merchant,
                'status': status,
                'timestamp': datetime.now(),
                'is_fraud_pattern': False
            }
            detector.process_transaction(trans)
        
        time.sleep(random.uniform(0.5, 1.5))

# ============================================
# STREAMLIT UI
# ============================================

st.set_page_config(
    page_title="Real-Time Fraud Detection",
    page_icon="🚨",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS
st.markdown("""
    <style>
    .metric-card {
        background-color: #f0f2f6;
        padding: 15px;
        border-radius: 10px;
        text-align: center;
    }
    .fraud-alert {
        background-color: #ffebee;
        border-left: 4px solid #d32f2f;
        padding: 10px;
        margin: 5px 0;
        border-radius: 5px;
    }
    .normal-transaction {
        background-color: #e8f5e9;
        border-left: 4px solid #4caf50;
        padding: 10px;
        margin: 5px 0;
        border-radius: 5px;
    }
    </style>
""", unsafe_allow_html=True)

# Title
st.title("🚨 REAL-TIME FRAUD DETECTION SYSTEM")
st.markdown("### Live Transaction Monitoring with AI-Powered Fraud Detection")

# Initialize detector
if 'detector' not in st.session_state:
    st.session_state.detector = RealTimeFraudDetector()
    st.session_state.generator_started = False
    st.session_state.start_time = datetime.now()

# Start generator thread
if not st.session_state.generator_started:
    st.session_state.generator_started = True
    thread = threading.Thread(
        target=generate_transactions,
        args=(st.session_state.detector,),
        daemon=True
    )
    thread.start()

# Sidebar
with st.sidebar:
    st.header("📊 System Control")
    
    # Status indicator
    runtime = (datetime.now() - st.session_state.start_time).seconds
    st.success(f"🟢 SYSTEM ACTIVE - Running for {runtime // 60}m {runtime % 60}s")
    
    st.markdown("---")
    
    # Statistics
    st.subheader("📈 Overall Stats")
    stats = st.session_state.detector.stats
    st.metric("Total Transactions", stats['total_transactions'])
    st.metric("Fraud Alerts", stats['total_fraud'])
    st.metric("Fraud Rate", f"{(stats['total_fraud']/max(stats['total_transactions'],1)*100):.1f}%")
    st.metric("Total Volume", f"${stats['total_amount']:,.0f}")
    
    st.markdown("---")
    
    # Control buttons
    if st.button("🔄 Reset Dashboard", use_container_width=True):
        st.session_state.detector = RealTimeFraudDetector()
        st.session_state.start_time = datetime.now()
        st.rerun()
    
    st.markdown("---")
    st.caption("Auto-refreshes every 2 seconds")

# Main metrics row
col1, col2, col3, col4 = st.columns(4)

with col1:
    st.metric(
        "💰 Transactions",
        stats['total_transactions'],
        delta=f"+{stats['total_transactions'] - stats.get('last_count', 0)}",
        delta_color="normal"
    )
    stats['last_count'] = stats['total_transactions']

with col2:
    st.metric(
        "🚨 Fraud Alerts",
        stats['total_fraud'],
        delta=f"{(stats['total_fraud']/max(stats['total_transactions'],1)*100):.1f}%",
        delta_color="inverse"
    )

with col3:
    avg_amount = stats['total_amount'] / max(stats['total_transactions'], 1)
    st.metric("💵 Avg Transaction", f"${avg_amount:.0f}")

with col4:
    success_rate = 100 - (stats['total_fraud'] / max(stats['total_transactions'], 1) * 100)
    st.metric("✅ Success Rate", f"{success_rate:.1f}%")

st.markdown("---")

# Two column layout for alerts and transactions
col_left, col_right = st.columns([2, 1])

with col_left:
    st.subheader("🚨 LIVE FRAUD ALERTS")
    
    alerts = list(st.session_state.detector.alerts)
    
    if alerts:
        for alert in alerts[:10]:  # Show last 10 alerts
            severity = "🔴 CRITICAL" if alert['fraud_score'] > 0.8 else "🟠 HIGH"
            st.markdown(f"""
            <div class="fraud-alert">
                <strong>{severity}</strong> - Card: {alert['card_id']}<br>
                💰 Amount: ${alert['amount']:,.2f}<br>
                📍 Location: {alert['location']} | 🏪 {alert['merchant']}<br>
                🎯 Score: {alert['fraud_score']:.0%}<br>
                📋 Reason: {alert['reasons']}<br>
                ⏰ Time: {alert['timestamp'].strftime('%H:%M:%S')}
            </div>
            """, unsafe_allow_html=True)
    else:
        st.info("💡 No fraud alerts yet. Waiting for suspicious transactions...")
        st.progress(0)
        time.sleep(0.1)
        st.rerun()

with col_right:
    st.subheader("📋 RECENT TRANSACTIONS")
    
    transactions = list(st.session_state.detector.transactions)
    
    if transactions:
        for trans in transactions[:15]:  # Show last 15 transactions
            emoji = "✅" if trans['status'] == 'success' else "❌"
            st.markdown(f"""
            <div class="normal-transaction">
                {emoji} <strong>{trans['card_id']}</strong><br>
                💵 ${trans['amount']:,.2f} | {trans['status']}<br>
                📍 {trans['location']} | {trans['merchant']}
            </div>
            """, unsafe_allow_html=True)
    else:
        st.info("Waiting for transactions...")

st.markdown("---")

# Charts
st.subheader("📊 Real-time Analytics")

# Create two charts
chart_col1, chart_col2 = st.columns(2)

with chart_col1:
    # Fraud alerts over time
    if alerts:
        alert_df = pd.DataFrame(alerts)
        alert_df['minute'] = pd.to_datetime(alert_df['timestamp']).dt.strftime('%H:%M')
        fraud_by_minute = alert_df.groupby('minute').size().reset_index(name='count')
        
        fig = px.line(fraud_by_minute, x='minute', y='count', 
                      title='Fraud Alerts Timeline',
                      labels={'count': 'Alerts', 'minute': 'Time'})
        fig.update_traces(line_color='red', line_width=2)
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Chart will appear when fraud is detected")

with chart_col2:
    # Fraud by card
    if alerts:
        card_fraud = pd.DataFrame(alerts)['card_id'].value_counts().head(5)
        fig = px.bar(x=card_fraud.values, y=card_fraud.index, 
                     orientation='h',
                     title='Top Compromised Cards',
                     labels={'x': 'Alerts', 'y': 'Card ID'})
        fig.update_traces(marker_color='red')
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Chart will appear when fraud is detected")

st.markdown("---")

# Real-time counter
placeholder = st.empty()
counter = 0
while True:
    counter += 1
    placeholder.caption(f"🔄 Live stream active | Auto-refreshing every 2 seconds | Total processed: {stats['total_transactions']} transactions")
    time.sleep(2)
    st.rerun()
