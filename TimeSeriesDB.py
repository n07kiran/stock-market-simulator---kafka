import json
import sys
from datetime import datetime
from confluent_kafka import Consumer, KafkaError
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS, WriteOptions

# --- CONFIGURATION ---
KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'stock-archiver-group', # Dedicated group for storage
    'auto.offset.reset': 'latest',
    'enable.auto.commit': True
}
TOPICS = ['stock_trades', 'stock_quotes']

# InfluxDB Settings (Must match docker-compose.yml)
INFLUX_URL = "http://localhost:8086"
INFLUX_TOKEN = "my-super-secret-auth-token"
INFLUX_ORG = "stock_market_org"
INFLUX_BUCKET = "stock_data"

def run_db_worker():
    # 1. Connect to InfluxDB
    try:
        db_client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
        # Use Batching for high throughput (write every 500ms or 100 records)
        write_api = db_client.write_api(write_options=WriteOptions(batch_size=100, flush_interval=500))
        print("✅ Connected to InfluxDB")
    except Exception as e:
        print(f"❌ Failed to connect to InfluxDB: {e}")
        sys.exit(1)

    # 2. Connect to Kafka
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe(TOPICS)
    print(f"🚀 DB Worker Started. Archiving {TOPICS}...")

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"⚠️ Kafka Error: {msg.error()}")
                continue

            try:
                # 3. Parse Data
                data = json.loads(msg.value().decode('utf-8'))
                
                symbol = data['symbol']
                price = data['price']
                ts_str = data['timestamp'] # "20231214-10:00:00.123"
                
                # Convert timestamp string to datetime object for Influx
                # Format: YYYYMMDD-HH:MM:SS.mmm
                dt_obj = datetime.strptime(ts_str, "%Y%m%d-%H:%M:%S.%f")

                # 4. Create InfluxDB Point
                # Measurement: 'stock_tick'
                # Tags: symbol, type (TRADE/BID/ASK)
                # Fields: price, quantity
                
                point = Point("stock_tick") \
                    .tag("symbol", symbol) \
                    .tag("type", data['type']) \
                    .field("price", float(price)) \
                    .field("quantity", int(data['quantity'])) \
                    .time(dt_obj)

                # 5. Write to Buffer (Async)
                write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)
                
                # Visual feedback (dots) to show activity without spamming logs
                sys.stdout.write(".")
                sys.stdout.flush()

            except Exception as e:
                print(f"\n❌ Error processing message: {e}")

    except KeyboardInterrupt:
        print("\n👋 Stopping DB Worker...")
    finally:
        write_api.close()
        db_client.close()
        consumer.close()

if __name__ == "__main__":
    run_db_worker()