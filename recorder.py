import threading, os
from http.server import HTTPServer, BaseHTTPRequestHandler
class H(BaseHTTPRequestHandler):
    def do_GET(self): self.send_response(200); self.end_headers(); self.wfile.write(b"OK")
threading.Thread(target=lambda: HTTPServer(("0.0.0.0", int(os.environ.get("PORT", 10000))), H).serve_forever(), daemon=True).start()
import json
import time
from datetime import datetime
import websocket
from supabase import create_client, Client

# ==========================================
# ⚙️ SETTINGS (यहाँ आपकी सही डिटेल्स पहले से हैं)
# ==========================================
SUPABASE_URL = "https://dsptsiaazhbdgtmsvxxa.supabase.co"
SUPABASE_KEY = "sb_publishable_tAYvVJGKtwyVHZdXsQPJyA_zdw-yOx2"

SYMBOL = "btcusdt"  # जिस कॉइन का डेटा चाहिए
TIMEFRAME = "1m"    # 1m कैंडल
# ==========================================

# Supabase से कनेक्ट करें
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

# करेंट कैंडल का डेटा स्टोर करने के लिए
current_candle = None
price_volumes = {}  # POC निकालने के लिए {price: volume}

def save_candle_to_db(candle, poc_price):
    """कैंडल पूरी होने पर उसे Supabase की 'candles' टेबल में सेव करें"""
    delta = candle["buy_vol"] - candle["sell_vol"]
    candle_id = f"{SYMBOL.upper()}_{TIMEFRAME}_{candle['time']}"
    
    # नए SQL टेबल के कॉलम से 100% मैच करता डेटा
    data = {
        "id": candle_id,
        "symbol": SYMBOL.upper(),
        "tf": TIMEFRAME,
        "time": int(candle["time"]),
        "open": float(candle["open"]),
        "close": float(candle["close"]),
        "total_vol": float(candle["total_vol"]),
        "buy_vol": float(candle["buy_vol"]),
        "sell_vol": float(candle["sell_vol"]),
        "delta": float(delta),
        "poc": float(poc_price)
    }
    
    try:
        supabase.table("candles").upsert(data).execute()
        dt = datetime.fromtimestamp(candle["time"] / 1000).strftime('%H:%M:%S')
        print(f"\n✅ [{dt}] सेव हुआ | Close: {candle['close']} | Delta: {delta:.2f} | POC: {poc_price}")
    except Exception as e:
        print(f"\n❌ डेटाबेस एरर: {e}")

def on_message(ws, message):
    print(".", end="", flush=True)  # हर ट्रेड आने पर एक डॉट छपेगा
    global current_candle, price_volumes
    
    trade = json.loads(message)
    price = float(trade['p'])
    qty = float(trade['q'])
    is_buyer_maker = trade['m']  # True = Sell Order, False = Buy Order
    trade_time_ms = int(trade['T'])
    
    # 1-मिनट कैंडल का स्टार्ट टाइम (ms में)
    candle_time = (trade_time_ms // 60000) * 60000
    
    # अगर नई कैंडल शुरू हो गई है, तो पिछली कैंडल सेव करें
    if current_candle is not None and candle_time > current_candle["time"]:
        poc_price = max(price_volumes, key=price_volumes.get) if price_volumes else current_candle["close"]
        save_candle_to_db(current_candle, poc_price)
        
        # नई कैंडल के लिए रीसेट करें
        current_candle = None
        price_volumes = {}

    # अगर पहली बार या नई कैंडल बन रही है
    if current_candle is None:
        current_candle = {
            "time": candle_time,
            "open": price,
            "close": price,
            "total_vol": 0.0,
            "buy_vol": 0.0,
            "sell_vol": 0.0
        }
    
    # डेटा अपडेट करें
    current_candle["close"] = price
    current_candle["total_vol"] += qty
    if is_buyer_maker:
        current_candle["sell_vol"] += qty
    else:
        current_candle["buy_vol"] += qty
        
    # POC के लिए हर प्राइस लेवल पर वॉल्यूम जोड़ें
    price_key = round(price, 1)
    price_volumes[price_key] = price_volumes.get(price_key, 0.0) + qty

def on_error(ws, error):
    print(f"\n⚠️ WebSocket एरर: {error}")

def on_close(ws, close_status_code, close_msg):
    print("\n🔌 कनेक्शन बंद हुआ। 3 सेकंड में दोबारा जुड़ रहा है...")
    time.sleep(3)
    start_recorder()

def on_open(ws):
    print(f"🚀 {SYMBOL.upper()} लाइव ऑर्डरफ्लो रिकॉर्डिंग शुरू... (बंद करने के लिए Ctrl+C दबाएँ)")

def start_recorder():
    # Binance Spot aggTrade WebSocket (बिना VPN के भी बेहतर चलता है)
    socket_url = f"wss://stream.binance.com:9443/ws/{SYMBOL}@aggTrade"
    ws = websocket.WebSocketApp(
        socket_url,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close
    )
    ws.run_forever()

if __name__ == "__main__":
    start_recorder()
