import sys
import json
import time
from datetime import datetime
from confluent_kafka import Consumer, KafkaError

# --- CONFIGURATION ---
KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'stock-ui-group',
    'auto.offset.reset': 'latest',  # UI needs REAL-TIME data, not history
    'enable.auto.commit': True
}
TOPICS = ['stock_trades', 'stock_quotes']

# --- STATE ---
# Structure: stocks[symbol] = { 'ltp': 0.0, 'bid': 0.0, 'ask': 0.0, 'last_ts': '...' }
stocks = {}

def clear_screen():
    # ANSI escape code to clear screen and move cursor to top-left
    sys.stdout.write("\033[H\033[J")

def print_dashboard():
    """
    Renders the Market Watch Table
    """
    clear_screen()
    print(f"=== 📈 LIVE MARKET WATCH [{datetime.now().strftime('%H:%M:%S')}] ===")
    print(f"{'SYMBOL':<15} | {'LTP (₹)':<10} | {'BID (₹)':<10} | {'ASK (₹)':<10} | {'UPDATED':<12}")
    print("-" * 70)
    
    # Sort by symbol for stable display
    for symbol in sorted(stocks.keys()):
        data = stocks[symbol]
        
        # Format prices to 2 decimal places
        ltp = f"{data.get('ltp', 0.0):.2f}"
        bid = f"{data.get('bid', 0.0):.2f}"
        ask = f"{data.get('ask', 0.0):.2f}"
        
        # FIX: Truncate milliseconds for cleaner UI (HH:MM:SS)
        # raw format: "YYYYMMDD-HH:MM:SS.mmm" -> split('-') -> "HH:MM:SS.mmm" -> split('.') -> "HH:MM:SS"
        raw_ts = data.get('last_ts', '')
        ts = raw_ts.split('-')[-1].split('.')[0] if raw_ts else "--:--:--"
        
        print(f"{symbol:<15} | {ltp:<10} | {bid:<10} | {ask:<10} | {ts:<12}")
    
    print("-" * 70)
    print("Press Ctrl+C to exit")

def run_ui():
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe(TOPICS)
    
    print("🚀 UI Consumer Started. Waiting for market data...")
    
    msg_count = 0

    try:
        while True:
            # Short timeout (0.1s) for responsive UI
            msg = consumer.poll(0.1)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"⚠️ Error: {msg.error()}")
                continue

            # --- PROCESS DATA ---
            try:
                data = json.loads(msg.value().decode('utf-8'))
                symbol = data['symbol']
                msg_type = data.get('type') # TRADE, BID, or ASK
                price = data['price']
                timestamp = data['timestamp']

                # Initialize stock if new
                if symbol not in stocks:
                    stocks[symbol] = {'ltp': 0.0, 'bid': 0.0, 'ask': 0.0}

                # Update State based on message type
                stocks[symbol]['last_ts'] = timestamp
                
                if msg_type == 'TRADE':
                    stocks[symbol]['ltp'] = price
                elif msg_type == 'BID':
                    stocks[symbol]['bid'] = price
                elif msg_type == 'ASK':
                    stocks[symbol]['ask'] = price

                # --- RENDER ---
                # Throttling: Repaint every 5 messages to prevent flickering
                msg_count += 1
                if msg_count % 5 == 0:
                    print_dashboard()

            except Exception as e:
                # Keep running even if one bad packet arrives
                pass

    except KeyboardInterrupt:
        print("\n👋 Exiting UI...")
    finally:
        consumer.close()

if __name__ == "__main__":
    run_ui()