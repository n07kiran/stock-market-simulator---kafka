import time
import random
import datetime
import json
from confluent_kafka import Producer

# --- CONFIGURATION ---
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPIC_TRADES = 'stock_trades'
TOPIC_QUOTES = 'stock_quotes'

# --- PART 1: MOCK EXCHANGE (Generates FIX 4.4 Data) ---
class MockNSEExchange:
    """
    Simulates an NSE Exchange Server.
    Generates:
    - Trades (MDEntryType=2)
    - Bids (MDEntryType=0)
    - Asks (MDEntryType=1)
    """
    def __init__(self):
        self.tickers = {
            "RELIANCE": 2400.00,
            "TCS": 3500.00,
            "INFY": 1500.00,
            "HDFCBANK": 1600.00
        }
        self.volatility = 0.002 # 0.2% variance

    def _generate_fix_message(self, symbol, base_price):
        """
        Randomly decides to generate a TRADE or a QUOTE (Bid/Ask)
        Returns: RAW FIX STRING (No helper labels)
        """
        # 1. Update Price
        change = random.gauss(0, self.volatility)
        current_price = round(base_price * (1 + change), 2)
        self.tickers[symbol] = current_price
        
        # FIX: Use local time instead of UTC to match User UI display
        timestamp = datetime.datetime.now().strftime('%Y%m%d-%H:%M:%S.%f')[:-3]
        
        # 2. Decide Type: 30% Trade, 70% Quote Update
        msg_type_decider = random.random()
        
        if msg_type_decider < 0.3:
            # --- TRADE EVENT ---
            # 269=2 (Trade), 270=Price, 271=Qty
            qty = random.randint(1, 100)
            fix_msg = (
                f"8=FIX.4.4|35=X|49=NSE|52={timestamp}|55={symbol}|"
                f"269=2|270={current_price}|271={qty}|10=000|"
            )
            return fix_msg
        else:
            # --- QUOTE EVENT (Incremental Refresh) ---
            # Send EITHER a Bid (0) OR an Ask (1) update
            
            is_bid = random.choice([True, False])
            
            if is_bid:
                # Update Bid (EntryType=0)
                price = round(current_price - 0.05, 2)
                qty = random.randint(100, 1000)
                entry_type = "0"
            else:
                # Update Ask (EntryType=1)
                price = round(current_price + 0.05, 2)
                qty = random.randint(100, 1000)
                entry_type = "1"

            fix_msg = (
                f"8=FIX.4.4|35=X|49=NSE|52={timestamp}|55={symbol}|"
                f"269={entry_type}|270={price}|271={qty}|10=000|"
            )
            return fix_msg

    def stream_data(self):
        while True:
            symbol = random.choice(list(self.tickers.keys()))
            yield self._generate_fix_message(symbol, self.tickers[symbol])
            time.sleep(0.2) # Fast updates (5 per second)

# --- PART 2: THE INGESTOR (Router Logic) ---
class TickerIngestor:
    def __init__(self):
        # Confluent Kafka Configuration
        conf = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'client.id': 'python-ticker-ingestor'
        }
        self.producer = Producer(conf)

    def delivery_report(self, err, msg):
        """ Called once for each message produced to indicate delivery result.
            Triggered by poll() or flush(). """
        if err is not None:
            print(f'Message delivery failed: {err}')
        # else:
        #     print(f'Message delivered to {msg.topic()} [{msg.partition()}]')

    def parse_and_route(self, raw_fix):
        """
        Parses raw FIX messages and determines destination based on MDEntryType (Tag 269)
        """
        try:
            # Quick & Dirty Parser (In prod, use a real FIX library)
            tags = {}
            for pair in raw_fix.split('|'):
                if '=' in pair:
                    k, v = pair.split('=')
                    tags[k] = v
            
            symbol = tags.get('55')
            timestamp = tags.get('52')
            
            # Identify Message Type from Tag 269 (MDEntryType)
            # 0 = Bid, 1 = Ask, 2 = Trade
            entry_type = tags.get('269')

            topic = None
            payload = None
            log_msg = ""

            # --- ROUTING LOGIC ---
            if entry_type == '2': # TRADE
                topic = TOPIC_TRADES
                payload = {
                    "type": "TRADE",
                    "symbol": symbol,
                    "price": float(tags.get('270')),
                    "quantity": int(tags.get('271')),
                    "timestamp": timestamp
                }
                log_msg = f"💰 [TRADE] -> {TOPIC_TRADES}: {symbol} @ {payload['price']}"

            elif entry_type in ['0', '1']: # QUOTE (Bid or Ask)
                topic = TOPIC_QUOTES
                side = "BID" if entry_type == "0" else "ASK"
                payload = {
                    "type": side,
                    "symbol": symbol,
                    "price": float(tags.get('270')),
                    "quantity": int(tags.get('271')),
                    "timestamp": timestamp
                }
                log_msg = f"📊 [QUOTE] -> {TOPIC_QUOTES}: {symbol} {side} @ {payload['price']}"
            
            else:
                print(f"⚠️ Unknown or Unsupported MDEntryType: {entry_type}")
                return

            # --- PRODUCE TO KAFKA ---
            if topic and payload:
                # Confluent Kafka produce() is asynchronous
                self.producer.produce(
                    topic, 
                    key=symbol.encode('utf-8'), 
                    value=json.dumps(payload).encode('utf-8'), 
                    callback=self.delivery_report
                )
                
                # Trigger any available delivery report callbacks from previous produce() calls
                self.producer.poll(0)
                
                print(log_msg)

        except Exception as e:
            print(f"Error parsing: {e}")

    def start(self, data_stream):
        print("🚀 Ingestor Started (Confluent Client). Routing Trades & Quotes...")
        try:
            for raw_fix in data_stream:
                self.parse_and_route(raw_fix)
        except KeyboardInterrupt:
            print("\nFlushing records...")
            self.producer.flush()

if __name__ == "__main__":
    exchange = MockNSEExchange()
    ingestor = TickerIngestor()
    ingestor.start(exchange.stream_data())