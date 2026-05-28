"""
COMPLETE FRAUD DETECTION SYSTEM - NO KAFKA NEEDED!
This runs everything in one Python file.
"""

import streamlit as st
import threading
import queue
import time
import random
import pandas as pd
from datetime import datetime
from collections import deque

# ============ PRODUCER ============
def generate_transactions(alert_queue):
    """Generate transactions and detect fraud internally"""
    cards = ["CARD_A", "CARD_B", "CARD_C", "CARD_D", "CARD_E"]
    locations = ["NY", "CA", "TX", "FL", "IL"]
    merchants = ["Amazon", "Walmart", "Target", "Best Buy", "Starbucks"]
    
    # Track failed attempts per card
    card_failures = {card: [] for card in cards}
    fraud_count = 0
    
    while True:
        card = random.choice(cards)
        
        # Simulate fraud pattern
        if random.random() < 0.15:  # 15% chance of fraud pattern
            # Send 2-3 failures quickly in sequence
            failures = random.randint(2, 3)
            for i in range(failures):
                trans = {
                    "card_id": card,
                    "amount": random.uniform(10, 100),
                    "location": random.choice(locations),
                    "merchant": random.choice(merchants),
                    "status": "fail",
                    "timestamp": datetime.now().strftime("%H:%M:%S")
                }
                card_failures[card].append(time.time())
            
            # Then a large success
            trans = {
                "card_id": card,
                "amount": random.uniform(5000, 15000),
                "location": random.choice(locations),
                "merchant": "JEWELRY",
                "status": "success",
                "timestamp": datetime.now().strftime("%H:%M:%S")
            }
            
            # Create fraud alert
            alert = {
                "card_id": card,
                "total_amount": trans["amount"],
                "fraud_score": 0.95,
                "fail_count": failures,
                "success_count": 1,
                "locations": ", ".join([random.choice(locations) for _ in range(failures)]),
                "alert_time": datetime.now(),
                "reason": f"{failures} failures then large transaction"
            }
            alert_queue.appendleft(alert)
            fraud_count += 1
            print(f"🚨 FRAUD DETECTED! {card} - ${trans['amount']:.2f}")
        
        else:
            # Normal transaction
            amount = random.uniform(10, 500)
            status = "success" if random.random() < 0.85 else "fail"
            trans = {
                "card_id": card,
                "amount": amount,
                "location": random.choice(locations),
                "merchant": random.choice(merchants),
                "status": status,
                "timestamp": datetime.now().strftime("%H:%M:%S")
            }
            print(f"{'✅' if status=='success' else '❌'} {card}: ${amount:.2f} ({status})")
        
        time.sleep(1.5)  # Control speed

# ============ DASHBOARD ============
st.set_page_config(page_title="Fraud Detection System", layout="wide")

st.title("🚨 Real-time Fraud Detection System")
st.success("✅ System Running - No Kafka Required!")

# Initialize alert storage
if 'alerts' not in st.session_state:
    st.session_state.alerts = deque(maxlen=50)

# Start producer in background thread
if 'producer_started' not in st.session_state:
    st.session_state.producer_started = True
    thread = threading.Thread(target=generate_transactions, args=(st.session_state.alerts,), daemon=True)
    thread.start()

# Sidebar
with st.sidebar:
    st.header("System Status")
    st.success("🟢 Active")
    
    alert_count = len(st.session_state.alerts)
    st.metric("Total Fraud Alerts", alert_count)
    
    st.markdown("---")
    
    if st.button("Clear All Alerts"):
        st.session_state.alerts.clear()
        st.rerun()

# Metrics
col1, col2, col3, col4 = st.columns(4)

with col1:
    st.metric("Fraud Alerts", len(st.session_state.alerts))

with col2:
    unique_cards = len(set([a.get('card_id', '') for a in st.session_state.alerts]))
    st.metric("Compromised Cards", unique_cards)

with col3:
    total_loss = sum([a.get('total_amount', 0) for a in st.session_state.alerts])
    st.metric("Potential Loss", f"${total_loss:,.0f}")

with col4:
    avg_score = sum([a.get('fraud_score', 0) for a in st.session_state.alerts]) / max(len(st.session_state.alerts), 1)
    st.metric("Avg Fraud Score", f"{avg_score:.0%}")

st.markdown("---")

# Alert table
st.subheader("📋 Recent Fraud Alerts")

if st.session_state.alerts:
    df = pd.DataFrame(st.session_state.alerts)
    df['alert_time'] = pd.to_datetime(df['alert_time']).dt.strftime('%H:%M:%S')
    st.dataframe(df[['alert_time', 'card_id', 'total_amount', 'fraud_score', 'fail_count', 'reason', 'locations']], use_container_width=True)
else:
    st.info("Waiting for transactions... Fraud alerts will appear here!")

st.markdown("---")

# Auto-refresh
if st.button("Refresh", use_container_width=True):
    st.rerun()

st.caption(f"Live monitoring | {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")