import json
import signal
import sys
import time
from datetime import datetime
from collections import defaultdict
from confluent_kafka import Consumer, KafkaError

# --- CONFIGURATION ---
KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'stock-analytics-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': True
}
TOPIC_TRADES = 'stock_trades'

# --- AGGREGATION STATE ---
# Structure: stats[date_key] = {'total_trades': 0, 'by_stock': { 'TCS': 0, ... }}
daily_stats = defaultdict(lambda: {'total_trades': 0, 'by_stock': defaultdict(int)})

def signal_handler(sig, frame):
    print("\n👋 Analytics Engine shutting down...")
    sys.exit(0)

def print_stats(date_key):
    """
    Pretty prints the statistics for a specific date
    """
    stats = daily_stats[date_key]
    
    # FIX 1: Format date from YYYYMMDD to YYYY-MM-DD
    try:
        formatted_date = datetime.strptime(date_key, "%Y%m%d").strftime("%Y-%m-%d")
    except ValueError:
        formatted_date = date_key # Fallback if parsing fails

    print("\033[H\033[J") # Clear console (ANSI escape code)
    print(f"=== 📊 ANALYTICS REPORT [{formatted_date}] ===")
    print(f"Total Market Trades: {stats['total_trades']}")
    print("-" * 30)
    print(f"{'STOCK':<15} | {'TRADES':<10} | {'SHARE OF VOL':<10}")
    print("-" * 30)
    
    # Sort stocks by trade count descending
    sorted_stocks = sorted(stats['by_stock'].items(), key=lambda x: x[1], reverse=True)
    
    for symbol, count in sorted_stocks:
        # FIX 3: Definition of Share of Volume
        # It is (Trades of this Stock / Total Market Trades) * 100
        percentage = (count / stats['total_trades']) * 100
        print(f"{symbol:<15} | {count:<10} | {percentage:>6.1f}%")
    print("-" * 30)
    print(f"Last Update: {datetime.now().strftime('%H:%M:%S')}")

def run_analytics():
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe([TOPIC_TRADES])
    
    print(f"🚀 Analytics Engine Started. Listening to '{TOPIC_TRADES}'...")

    signal.signal(signal.SIGINT, signal_handler)

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f"⚠️ Consumer error: {msg.error()}")
                    continue

            try:
                payload = json.loads(msg.value().decode('utf-8'))
                
                if payload.get('type') != 'TRADE':
                    continue

                timestamp_str = payload['timestamp']
                date_key = timestamp_str.split('-')[0] # Get YYYYMMDD
                symbol = payload['symbol']

                daily_stats[date_key]['total_trades'] += 1
                daily_stats[date_key]['by_stock'][symbol] += 1

                if daily_stats[date_key]['total_trades'] % 10 == 0:
                    print_stats(date_key)

            except json.JSONDecodeError:
                print(f"❌ Failed to decode JSON: {msg.value()}")
            except KeyError as e:
                print(f"❌ Missing field in data: {e}")

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == "__main__":
    run_analytics()