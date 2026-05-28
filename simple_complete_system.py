"""
COMPLETE REAL-TIME FRAUD DETECTION SYSTEM
This runs everything in one Python file with real-time data processing.
"""

import streamlit as st
import threading
import time
import random
import pandas as pd
from datetime import datetime
from collections import deque
import json

# ============ REAL-TIME DATA PRODUCER ============
def generate_real_time_transactions(transaction_queue, alert_queue):
    """Generate continuous real-time transaction data"""
    cards = ["CARD_A", "CARD_B", "CARD_C", "CARD_D", "CARD_E", "CARD_F", "CARD_G"]
    locations = ["NY", "CA", "TX", "FL", "IL", "WA", "GA"]
    merchants = ["Amazon", "Walmart", "Target", "Best Buy", "Starbucks", "McDonald's", "Uber", "Netflix"]
    
    # Track card activity for fraud detection
    card_activity = {card: {"failures": [], "successes": [], "total_amount": 0} for card in cards}
    
    while True:
        card = random.choice(cards)
        
        # Simulate real-time transaction patterns
        amount = random.uniform(5, 2000)  # More realistic amounts
        location = random.choice(locations)
        merchant = random.choice(merchants)
        
        # Fraud patterns
        is_fraud_attempt = False
        
        # Check for rapid failures (card testing)
        recent_failures = [t for t in card_activity[card]["failures"] if time.time() - t < 300]  # Last 5 minutes
        if len(recent_failures) >= 2 and random.random() < 0.7:
            is_fraud_attempt = True
            amount = random.uniform(5000, 20000)  # Large fraudulent transaction
            merchant = "HIGH_VALUE_STORE"
        
        # High amount after failures
        elif card_activity[card]["total_amount"] > 5000 and random.random() < 0.3:
            is_fraud_attempt = True
            amount = random.uniform(8000, 25000)
        
        # Normal transaction
        status = "success" if not is_fraud_attempt and random.random() < 0.88 else "fail"
        
        # Create transaction
        transaction = {
            "card_id": card,
            "amount": round(amount, 2),
            "location": location,
            "merchant": merchant,
            "status": status,
            "timestamp": datetime.now(),
            "unix_time": time.time()
        }
        
        # Add to transaction queue for display
        transaction_queue.appendleft(transaction)
        
        # Update card activity
        if status == "fail":
            card_activity[card]["failures"].append(time.time())
        else:
            card_activity[card]["successes"].append(time.time())
            card_activity[card]["total_amount"] += amount
        
        # Clean old data (keep last 10 minutes)
        cutoff = time.time() - 600
        card_activity[card]["failures"] = [t for t in card_activity[card]["failures"] if t > cutoff]
        card_activity[card]["successes"] = [t for t in card_activity[card]["successes"] if t > cutoff]
        
        # Fraud detection logic
        if is_fraud_attempt or len(recent_failures) >= 3 or card_activity[card]["total_amount"] > 10000:
            alert = {
                "card_id": card,
                "total_amount": amount,
                "fraud_score": 0.95 if is_fraud_attempt else 0.85,
                "fail_count": len(recent_failures),
                "success_count": len(card_activity[card]["successes"]),
                "locations": location,
                "alert_time": datetime.now(),
                "reason": "Suspicious transaction pattern detected"
            }
            alert_queue.appendleft(alert)
            print(f"🚨 FRAUD ALERT: {card} - ${amount:.2f} at {merchant}")
        
        # Control transaction rate (real-time simulation)
        time.sleep(random.uniform(0.5, 2.0))  # 0.5-2 seconds between transactions

# ============ REAL-TIME DASHBOARD ============
st.set_page_config(page_title="Real-Time Fraud Detection", layout="wide", page_icon="🚨")

st.title("🚨 Real-Time Fraud Detection System")
st.markdown("*Live transaction monitoring and fraud detection*")

# Initialize session state
if 'transactions' not in st.session_state:
    st.session_state.transactions = deque(maxlen=100)
if 'alerts' not in st.session_state:
    st.session_state.alerts = deque(maxlen=50)
if 'producer_started' not in st.session_state:
    st.session_state.producer_started = False

# Start real-time producer
if not st.session_state.producer_started:
    st.session_state.producer_started = True
    producer_thread = threading.Thread(
        target=generate_real_time_transactions, 
        args=(st.session_state.transactions, st.session_state.alerts), 
        daemon=True
    )
    producer_thread.start()
    st.success("✅ Real-time transaction generator started!")

# Sidebar controls
with st.sidebar:
    st.header("⚙️ System Controls")
    st.success("🟢 System Active - Processing Real-Time Data")
    
    col1, col2 = st.columns(2)
    with col1:
        st.metric("Active Transactions", len(st.session_state.transactions))
    with col2:
        st.metric("Fraud Alerts", len(st.session_state.alerts))
    
    st.markdown("---")
    
    if st.button("🧹 Clear All Data"):
        st.session_state.transactions.clear()
        st.session_state.alerts.clear()
        st.rerun()
    
    st.markdown("---")
    st.caption("Real-time processing active")

# Main dashboard
tab1, tab2, tab3 = st.tabs(["📊 Dashboard", "💳 Transactions", "🚨 Fraud Alerts"])

with tab1:
    st.header("Real-Time Metrics")
    
    # Calculate metrics
    total_transactions = len(st.session_state.transactions)
    fraud_alerts = len(st.session_state.alerts)
    success_rate = sum(1 for t in st.session_state.transactions if t['status'] == 'success') / max(total_transactions, 1)
    total_volume = sum(t['amount'] for t in st.session_state.transactions)
    
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("Total Transactions", f"{total_transactions:,}")
    
    with col2:
        st.metric("Success Rate", f"{success_rate:.1%}")
    
    with col3:
        st.metric("Fraud Alerts", fraud_alerts)
    
    with col4:
        st.metric("Total Volume", f"${total_volume:,.0f}")
    
    # Real-time chart
    if st.session_state.transactions:
        st.subheader("Transaction Volume (Last 20)")
        recent_trans = list(st.session_state.transactions)[:20]
        chart_data = pd.DataFrame({
            'Time': [t['timestamp'].strftime('%H:%M:%S') for t in recent_trans],
            'Amount': [t['amount'] for t in recent_trans],
            'Status': [t['status'] for t in recent_trans]
        })
        
        # Color based on status
        color_map = {'success': '#2ecc71', 'fail': '#e74c3c'}
        chart_data['Color'] = chart_data['Status'].map(color_map)
        
        st.bar_chart(chart_data.set_index('Time')['Amount'], color=chart_data['Color'].tolist())

with tab2:
    st.header("Live Transaction Feed")
    
    if st.session_state.transactions:
        df = pd.DataFrame(st.session_state.transactions)
        df['timestamp'] = df['timestamp'].dt.strftime('%H:%M:%S')
        
        # Color code status
        def color_status(val):
            color = '#2ecc71' if val == 'success' else '#e74c3c'
            return f'background-color: {color}; color: white'
        
        styled_df = df[['timestamp', 'card_id', 'amount', 'merchant', 'location', 'status']].style.applymap(color_status, subset=['status'])
        st.dataframe(styled_df, use_container_width=True)
    else:
        st.info("Waiting for transactions...")

with tab3:
    st.header("Fraud Detection Alerts")
    
    if st.session_state.alerts:
        df = pd.DataFrame(st.session_state.alerts)
        df['alert_time'] = df['alert_time'].dt.strftime('%H:%M:%S')
        
        # High-risk styling
        def highlight_high_risk(row):
            if row['fraud_score'] > 0.9:
                return ['background-color: #ffcccc'] * len(row)
            elif row['fraud_score'] > 0.8:
                return ['background-color: #fff2cc'] * len(row)
            return [''] * len(row)
        
        styled_df = df[['alert_time', 'card_id', 'total_amount', 'fraud_score', 'fail_count', 'reason']].style.apply(highlight_high_risk, axis=1)
        st.dataframe(styled_df, use_container_width=True)
        
        # Alert summary
        high_risk = sum(1 for a in st.session_state.alerts if a['fraud_score'] > 0.9)
        st.metric("High-Risk Alerts (>90%)", high_risk)
    else:
        st.info("No fraud alerts yet. System is monitoring transactions in real-time.")

# Auto-refresh every 2 seconds
time.sleep(2)
st.rerun()