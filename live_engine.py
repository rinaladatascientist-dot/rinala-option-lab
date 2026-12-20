import os
import time
import pyotp
from dotenv import load_dotenv
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2

# 1. Load credentials from .env
load_dotenv()
API_KEY = os.getenv("ANGEL_API_KEY")
CLIENT_CODE = os.getenv("ANGEL_CLIENT_CODE")
MPIN = os.getenv("ANGEL_MPIN")
TOTP_SECRET = os.getenv("ANGEL_TOTP_SECRET")

# 2. Authenticate with Angel One SmartAPI
smart_api = SmartConnect(api_key=API_KEY)
totp_code = pyotp.TOTP(TOTP_SECRET).now()
session = smart_api.generateSession(CLIENT_CODE, MPIN, totp_code)

if not session.get("status"):
    raise RuntimeError(f"Login failed: {session}")

auth_token = session["data"]["jwtToken"]
feed_token = smart_api.getfeedToken()
print(f"[OK] Logged in as {CLIENT_CODE}. Feed token acquired.")

# 3. Configure WebSocket 2.0 for Nifty 50 (NSE) & Sensex (BSE)
# Exchange Types: 1 = NSE Cash/Index, 3 = BSE Cash/Index
# Modes: 1 = LTP, 2 = Quote, 3 = SnapQuote
CORRELATION_ID = "nifty_sensex_stream"
MODE = 2  # Quote mode (LTP, Open, High, Low, Close, Volume)
TOKEN_LIST = [
    {"exchangeType": 1, "tokens": ["99926000"]},  # NIFTY 50
    {"exchangeType": 3, "tokens": ["99919000"]},  # SENSEX
]

sws = SmartWebSocketV2(auth_token, API_KEY, CLIENT_CODE, feed_token)

def on_open(wsapp):
    print("[WS OPEN] Subscribing to NIFTY 50 & SENSEX...")
    sws.subscribe(CORRELATION_ID, MODE, TOKEN_LIST)

def on_data(wsapp, message):
    token = message.get("token")
    ltp = message.get("last_traded_price", 0) / 100.0  # Angel One sends prices in paise
    symbol = "NIFTY 50" if token == "99926000" else "SENSEX" if token == "99919000" else token
    print(f"[{time.strftime('%H:%M:%S')}] {symbol}: {ltp:.2f}")

def on_error(wsapp, error):
    print(f"[WS ERROR] {error}")

def on_close(wsapp):
    print("[WS CLOSED]")

sws.on_open = on_open
sws.on_data = on_data
sws.on_error = on_error
sws.on_close = on_close

# Start blocking WebSocket stream
sws.connect()