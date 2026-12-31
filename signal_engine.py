import os
import json
import time
import pickle
import calendar
import datetime
import threading
import pyotp
import requests
import pandas as pd
import pandas_ta as ta
from dotenv import load_dotenv
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2

load_dotenv()

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))


def ist_now() -> datetime.datetime:
    return datetime.datetime.now(IST).replace(tzinfo=None)


def ist_today() -> datetime.date:
    return datetime.datetime.now(IST).date()


API_KEY = os.getenv("ANGEL_API_KEY")
CLIENT_CODE = os.getenv("ANGEL_CLIENT_CODE")
MPIN = os.getenv("ANGEL_MPIN")
TOTP_SECRET = os.getenv("ANGEL_TOTP_SECRET")

INDICES = {
    "NIFTY 50":   {"exchange": "NSE", "exch_type": 1, "token": "99926000", "step": 50,  "underlying": "NIFTY",     "is_weekly": True},
    "SENSEX":     {"exchange": "BSE", "exch_type": 3, "token": "99919000", "step": 100, "underlying": "SENSEX",    "is_weekly": True},
    "BANK NIFTY": {"exchange": "NSE", "exch_type": 1, "token": "99926009", "step": 100, "underlying": "BANKNIFTY", "is_weekly": False},
}

LARGE_CAP_FO = [
    {"symbol": "RELIANCE-EQ",   "name": "RELIANCE",   "token": "2885",  "step": 20, "bucket": "Large-Cap"},
    {"symbol": "HDFCBANK-EQ",   "name": "HDFCBANK",   "token": "1333",  "step": 10, "bucket": "Large-Cap"},
    {"symbol": "ICICIBANK-EQ",  "name": "ICICIBANK",  "token": "4963",  "step": 10, "bucket": "Large-Cap"},
    {"symbol": "INFY-EQ",       "name": "INFY",       "token": "1594",  "step": 20, "bucket": "Large-Cap"},
    {"symbol": "TCS-EQ",        "name": "TCS",        "token": "11536", "step": 50, "bucket": "Large-Cap"},
    {"symbol": "SBIN-EQ",       "name": "SBIN",       "token": "3045",  "step": 10, "bucket": "Large-Cap"},
    {"symbol": "BHARTIARTL-EQ", "name": "BHARTIARTL", "token": "10604", "step": 20, "bucket": "Large-Cap"},
    {"symbol": "AXISBANK-EQ",   "name": "AXISBANK",   "token": "5900",  "step": 10, "bucket": "Large-Cap"},
    {"symbol": "LT-EQ",         "name": "LT",         "token": "11483", "step": 20, "bucket": "Large-Cap"},
    {"symbol": "TATAMOTORS-EQ", "name": "TATAMOTORS", "token": "3456",  "step": 10, "bucket": "Large-Cap"},
]

SWING_FO_UNIVERSE = [
    {"name": "IRFC",       "step": 5,  "bucket": "Low-Premium Swing"},
    {"name": "RVNL",       "step": 10, "bucket": "Low-Premium Swing"},
    {"name": "BEL",        "step": 5,  "bucket": "Low-Premium Swing"},
    {"name": "BHEL",       "step": 5,  "bucket": "Low-Premium Swing"},
    {"name": "SAIL",       "step": 2,  "bucket": "Low-Premium Swing"},
    {"name": "TATASTEEL",  "step": 2,  "bucket": "Low-Premium Swing"},
    {"name": "PFC",        "step": 10, "bucket": "Low-Premium Swing"},
    {"name": "RECLTD",     "step": 10, "bucket": "Low-Premium Swing"},
    {"name": "VEDL",       "step": 10, "bucket": "Low-Premium Swing"},
    {"name": "ONGC",       "step": 5,  "bucket": "Low-Premium Swing"},
    {"name": "NTPC",       "step": 5,  "bucket": "Low-Premium Swing"},
    {"name": "BANKBARODA", "step": 5,  "bucket": "Low-Premium Swing"},
    {"name": "CANBK",      "step": 2,  "bucket": "Low-Premium Swing"},
    {"name": "IDFCFIRSTB", "step": 1,  "bucket": "Low-Premium Swing"},
    {"name": "PNB",        "step": 2,  "bucket": "Low-Premium Swing"},
    {"name": "NMDC",       "step": 5,  "bucket": "Low-Premium Swing"},
    {"name": "COALINDIA",  "step": 5,  "bucket": "Low-Premium Swing"},
    {"name": "HINDALCO",   "step": 10, "bucket": "Low-Premium Swing"},
]

CACHE_FILE = "candle_cache.pkl"
SCRIP_CACHE_FILE = "scrip_master_v3.pkl"
MAX_ADVERSE_CANDLES = 4


class MarketSignalEngine:
    def __init__(self):
        self.smart_api = SmartConnect(api_key=API_KEY)
        totp_code = pyotp.TOTP(TOTP_SECRET).now()
        session = self.smart_api.generateSession(CLIENT_CODE, MPIN, totp_code)
        if not session.get("status"):
            raise RuntimeError(f"SmartAPI Login Failed: {session}")

        self.auth_token = session["data"]["jwtToken"]
        self.feed_token = self.smart_api.getfeedToken()
        self.live_ltp = {}
        self.lock = threading.Lock()
        self.api_lock = threading.Lock()
        self.last_api_call = 0.0
        self.rate_limit_until = 0.0
        self.ws_running = False
        self._cache = self._load_disk_cache()
        self._opt_df, self._fut_df, self._eq_map = self._load_scrip_master()
        self._oi_cache = {}
        self._cas_cache = {}
        self._vwap_cache = {}
        self._opt_ltp_cache = {}
        self._opt_peak_prem = {}
        self._breadth_score = 0.0
        self.holidays = self._load_exchange_holidays()

    def _load_exchange_holidays(self) -> dict:
        hol_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "holidays.json")
        if os.path.exists(hol_file):
            try:
                with open(hol_file, "r", encoding="utf-8") as f:
                    return json.load(f)
            except Exception:
                pass
        return {}

    def _load_disk_cache(self):
        if os.path.exists(CACHE_FILE):
            try:
                with open(CACHE_FILE, "rb") as f:
                    return pickle.load(f)
            except Exception:
                return {}
        return {}

    def _save_disk_cache(self):
        try:
            with open(CACHE_FILE, "wb") as f:
                pickle.dump(self._cache, f)
        except Exception:
            pass

    def _load_scrip_master(self):
        today_str = ist_today().strftime("%Y-%m-%d")
        if os.path.exists(SCRIP_CACHE_FILE):
            try:
                with open(SCRIP_CACHE_FILE, "rb") as f:
                    saved_date, saved_opt_df, saved_fut_df, saved_eq_map = pickle.load(f)
                if saved_date == today_str and not saved_opt_df.empty and saved_eq_map:
                    return saved_opt_df, saved_fut_df, saved_eq_map
            except Exception:
                pass

        try:
            url = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
            raw = requests.get(url, timeout=25).json()
            df_all = pd.DataFrame(raw)

            opt_df = df_all[df_all["instrumenttype"].isin(["OPTIDX", "OPTSTK"])].copy()
            opt_df["expiry_dt"] = pd.to_datetime(opt_df["expiry"], format="%d%b%Y", errors="coerce")
            opt_df = opt_df.dropna(subset=["expiry_dt"])
            opt_df["clean_strike"] = (pd.to_numeric(opt_df["strike"], errors="coerce") / 100.0).astype(int)
            opt_df["lotsize_int"] = pd.to_numeric(opt_df["lotsize"], errors="coerce").fillna(1).astype(int)

            fut_df = df_all[df_all["instrumenttype"] == "FUTIDX"].copy()
            fut_df["expiry_dt"] = pd.to_datetime(fut_df["expiry"], format="%d%b%Y", errors="coerce")
            fut_df = fut_df.dropna(subset=["expiry_dt"])

            eq_df = df_all[(df_all["exch_seg"] == "NSE") & (df_all["symbol"].str.endswith("-EQ"))]
            eq_map = dict(zip(eq_df["name"], eq_df["token"]))

            with open(SCRIP_CACHE_FILE, "wb") as f:
                pickle.dump((today_str, opt_df, fut_df, eq_map), f)
            return opt_df, fut_df, eq_map
        except Exception as e:
            print(f"[SCRIP MASTER WARNING] {e}")
            return pd.DataFrame(), pd.DataFrame(), {}

    def is_rate_limited(self) -> bool:
        return time.time() < self.rate_limit_until

    def _throttle(self, min_gap=1.1):
        with self.api_lock:
            now = time.time()
            if now < self.rate_limit_until:
                time.sleep(min(3.0, self.rate_limit_until - now))
            elapsed = time.time() - self.last_api_call
            if elapsed < min_gap:
                time.sleep(min_gap - elapsed)
            self.last_api_call = time.time()

    def _mark_rate_limited(self, cooldown_sec=30.0):
        self.rate_limit_until = time.time() + cooldown_sec

    def get_cas_status(self, exchange: str, token: str):
        """SEBI Revised CAS & F&O Timings (Effective Dec 7, 2026): CAS runs 3:30-3:40 PM, F&O till 3:45 PM."""
        hhmm = ist_now().strftime("%H:%M")
        if "15:15" <= hhmm <= "15:29":
            phase = "CAS Ref VWAP Window (3:15-3:30 PM)"
        elif hhmm == "15:30":
            phase = "CAS Ref Price Calc (3:30-3:31 PM)"
        elif "15:31" <= hhmm <= "15:35":
            phase = "CAS Open Order Entry (3:31-3:36 PM)"
        elif "15:36" <= hhmm <= "15:40":
            phase = "CAS Limit-Only & Random Close (3:36-3:40 PM)"
        elif "15:41" <= hhmm <= "15:45":
            phase = "Post-CAS F&O Extended Window (Till 3:45 PM)"
        else:
            phase = "Regular Continuous Session"

        if not ("15:15" <= hhmm <= "15:45") or self.is_rate_limited():
            return {"phase": phase, "ref_price": None}

        cache_key = f"cas_{exchange}_{token}"
        now_ts = time.time()
        if cache_key in self._cas_cache and (now_ts - self._cas_cache[cache_key][0]) < 60:
            return {"phase": phase, "ref_price": self._cas_cache[cache_key][1]}

        ref_px = None
        self._throttle(1.2)
        try:
            res = self.smart_api.getMarketData("FULL", {exchange: [str(token)]})
            if res and res.get("errorcode") == "AB1021":
                self._mark_rate_limited()
            elif res and res.get("status") and res.get("data"):
                fetched = res["data"].get("fetched", [])
                if fetched:
                    raw_ref = fetched[0].get("referenceLimitPrice") or fetched[0].get("reference_limit_price")
                    if raw_ref and float(raw_ref) > 0:
                        ref_px = round(float(raw_ref), 2)
        except Exception:
            pass

        self._cas_cache[cache_key] = (now_ts, ref_px)
        return {"phase": phase, "ref_price": ref_px}

    def get_option_details(self, underlying: str, strike: int, opt_type: str, force_next_expiry: bool = False):
        exch_default = "BFO" if underlying == "SENSEX" else "NFO"
        fallback = {
            "label": f"{underlying} {strike} {opt_type}",
            "symbol": f"{underlying} {strike} {opt_type}",
            "token": None,
            "exch_seg": exch_default,
            "lotsize": 1,
            "dte": None,
        }
        if self._opt_df is None or self._opt_df.empty:
            return fallback

        today_dt = pd.Timestamp(ist_today())
        subset = self._opt_df[
            (self._opt_df["name"] == underlying)
            & (self._opt_df["clean_strike"] == int(strike))
            & (self._opt_df["symbol"].str.endswith(opt_type))
            & (self._opt_df["expiry_dt"] >= today_dt)
        ].sort_values("expiry_dt")

        if subset.empty:
            return fallback

        nearest = subset.iloc[0]
        dte = int((nearest["expiry_dt"] - today_dt).days)

        if (force_next_expiry and dte <= 1 and len(subset) > 1) or (
            dte == 0 and ist_now().strftime("%H:%M") >= "14:00" and len(subset) > 1
        ):
            nearest = subset.iloc[1]
            dte = int((nearest["expiry_dt"] - today_dt).days)

        return {
            "label": f"{nearest['symbol']} ({dte}d)",
            "symbol": str(nearest["symbol"]),
            "token": str(nearest["token"]),
            "exch_seg": str(nearest["exch_seg"]),
            "lotsize": int(nearest["lotsize_int"]),
            "dte": dte,
        }

    def fetch_live_option_ltp(self, exch_seg: str, token: str):
        if not token:
            return 0.0
        tok_str = str(token)
        now_ts = time.time()
        if tok_str in self._opt_ltp_cache and (now_ts - self._opt_ltp_cache[tok_str][0]) < 30:
            return self._opt_ltp_cache[tok_str][1]

        if self.is_rate_limited():
            return self._opt_ltp_cache.get(tok_str, (0, 0.0))[1]

        self._throttle(1.2)
        try:
            res = self.smart_api.getMarketData("LTP", {exch_seg: [tok_str]})
            if res and res.get("errorcode") == "AB1021":
                self._mark_rate_limited()
                return self._opt_ltp_cache.get(tok_str, (0, 0.0))[1]
            if res and res.get("status") and res.get("data"):
                fetched = res["data"].get("fetched", [])
                if fetched:
                    val = float(fetched[0].get("ltp", 0.0))
                    if val > 0:
                        self._opt_ltp_cache[tok_str] = (now_ts, val)
                        return val
        except Exception as e:
            print(f"[QUOTE TIMEOUT/WARN {tok_str}] {e}")
            prev_val = self._opt_ltp_cache.get(tok_str, (0, 0.0))[1]
            self._opt_ltp_cache[tok_str] = (now_ts - 10, prev_val)
            return prev_val

        return self._opt_ltp_cache.get(tok_str, (0, 0.0))[1]

    def fetch_batch_option_ltps(self, token_requests: list):
        """Fetch multiple NFO/BFO option LTPs with timeout backoff so slow Angel One quotes never freeze the UI."""
        now_ts = time.time()
        by_exch = {}
        for exch, tok in token_requests:
            if not tok:
                continue
            tok_s = str(tok)
            if tok_s not in self._opt_ltp_cache or (now_ts - self._opt_ltp_cache[tok_s][0]) >= 30:
                by_exch.setdefault(exch, set()).add(tok_s)

        if self.is_rate_limited():
            return {str(tok): self._opt_ltp_cache.get(str(tok), (0, 0.0))[1] for _, tok in token_requests if tok}

        for exch, toks in by_exch.items():
            self._throttle(1.2)
            try:
                res = self.smart_api.getMarketData("LTP", {exch: list(toks)})
                if res and res.get("errorcode") == "AB1021":
                    self._mark_rate_limited()
                    break
                if res and res.get("status") and res.get("data"):
                    for item in res["data"].get("fetched", []):
                        t_id = str(item.get("symbolToken"))
                        val = float(item.get("ltp", 0.0))
                        if val > 0:
                            self._opt_ltp_cache[t_id] = (now_ts, val)
            except Exception as e:
                print(f"[BATCH QUOTE TIMEOUT/WARN {exch}] {e}")
                for t_id in toks:
                    prev_val = self._opt_ltp_cache.get(t_id, (0, 0.0))[1]
                    self._opt_ltp_cache[t_id] = (now_ts - 10, prev_val)

        return {str(tok): self._opt_ltp_cache.get(str(tok), (0, 0.0))[1] for _, tok in token_requests if tok}

    def _compute_dynamic_option_sl(self, track_key: str, live_prem: float, adverse_streak: int) -> tuple:
        """
        Dynamic trailing option SL based on highest premium observed for the active trade.
        Tightens automatically as adverse dip/up candles accumulate.
        """
        prev_peak = self._opt_peak_prem.get(track_key, live_prem)
        peak_prem = max(prev_peak, live_prem)
        self._opt_peak_prem[track_key] = peak_prem

        if adverse_streak >= 3:
            sl_mult = 0.90  # -10% from peak on 3rd adverse candle
        elif adverse_streak == 2:
            sl_mult = 0.85  # -15% from peak on 2nd adverse candle
        else:
            sl_mult = 0.80  # -20% trailing base SL

        dyn_opt_sl = round(peak_prem * sl_mult, 2)
        return dyn_opt_sl, round(peak_prem, 2)

    def get_index_otm_calls_and_puts(self, analysis_map: dict, otm_steps: int = 3):
        """Compute 3-strike OTM CE & OTM PE setups for NIFTY 50, SENSEX, and BANK NIFTY in batched LTP fetches."""
        specs = []
        token_reqs = []

        for idx_name in ["NIFTY 50", "SENSEX", "BANK NIFTY"]:
            d = analysis_map.get(idx_name)
            if not d:
                continue
            cfg = INDICES[idx_name]
            spot = float(d["ltp"])
            step = cfg["step"]
            atm = round(spot / step) * step
            otm_ce_strike = atm + (otm_steps * step)
            otm_pe_strike = atm - (otm_steps * step)

            ce_opt = self.get_option_details(cfg["underlying"], otm_ce_strike, "CE", force_next_expiry=False)
            pe_opt = self.get_option_details(cfg["underlying"], otm_pe_strike, "PE", force_next_expiry=False)

            if ce_opt["token"]:
                token_reqs.append((ce_opt["exch_seg"], ce_opt["token"]))
            if pe_opt["token"]:
                token_reqs.append((pe_opt["exch_seg"], pe_opt["token"]))

            specs.append((idx_name, d, atm, otm_ce_strike, otm_pe_strike, ce_opt, pe_opt))

        ltp_map = self.fetch_batch_option_ltps(token_reqs)
        rows = []

        for idx_name, d, atm, ce_st, pe_st, ce_opt, pe_opt in specs:
            spot = float(d["ltp"])
            adx = float(d["adx"])
            rsi = float(d["rsi"])
            pcr = float(d["pcr"])
            vwap = d.get("vwap")
            call_wall = d.get("call_wall")
            put_wall = d.get("put_wall")

            ce_ltp = ltp_map.get(ce_opt["token"], 0.0)
            pe_ltp = ltp_map.get(pe_opt["token"], 0.0)

            bull_ok = (vwap is None or spot > vwap) and rsi >= 54 and adx >= 18
            bear_ok = (vwap is None or spot < vwap) and rsi <= 46 and adx >= 18

            if bull_ok and (not call_wall or call_wall > ce_st):
                otm_bias = f"BUY OTM CE ({otm_steps} Strikes)"
                active_ltp = ce_ltp
                lot_sz = ce_opt["lotsize"]
            elif bear_ok and (not put_wall or put_wall < pe_st):
                otm_bias = f"BUY OTM PE ({otm_steps} Strikes)"
                active_ltp = pe_ltp
                lot_sz = pe_opt["lotsize"]
            else:
                otm_bias = "WAIT (No Gamma Breakout)"
                active_ltp = 0.0
                lot_sz = 0

            sl_px = round(active_ltp * 0.72, 2) if active_ltp > 0 else 0.0
            t1_px = round(active_ltp * 1.50, 2) if active_ltp > 0 else 0.0
            t2_px = round(active_ltp * 2.00, 2) if active_ltp > 0 else 0.0

            rows.append({
                "Index": idx_name,
                "Spot / ATM": f"{spot:,.1f} / {atm}",
                "OTM Signal": otm_bias,
                f"+{otm_steps} OTM Call (CE)": f"{ce_opt['label']} @ ₹{ce_ltp:.1f}" if ce_ltp > 0 else ce_opt["label"],
                f"-{otm_steps} OTM Put (PE)": f"{pe_opt['label']} @ ₹{pe_ltp:.1f}" if pe_ltp > 0 else pe_opt["label"],
                "Active OTM Entry / SL / T1 / T2": (
                    f"₹{active_ltp:.1f} | SL ₹{sl_px:.1f} | T1 ₹{t1_px:.1f} | T2 ₹{t2_px:.1f}"
                    if active_ltp > 0 else "-"
                ),
                "1-Lot OTM Cost": f"₹{active_ltp * lot_sz:,.0f}" if active_ltp > 0 else "-",
                "Context": f"ADX {adx} | RSI {rsi} | PCR {pcr}",
            })

        return rows

    def evaluate_open_position(self, underlying: str, strike: int, opt_type: str, entry_ltp: float, lots: int, spot_ltp: float, vwap_level, adx: float, call_wall, put_wall):
        opt = self.get_option_details(underlying, int(strike), opt_type, force_next_expiry=False)
        live_ltp = self.fetch_live_option_ltp(opt["exch_seg"], opt["token"])
        lot_size = opt["lotsize"]
        qty = lots * lot_size
        dte = opt["dte"] if opt["dte"] is not None else 1

        if live_ltp <= 0:
            return {
                "Contract": opt["label"],
                "Spot / Strike": f"{spot_ltp:,.1f} / {strike}",
                "Entry → Live LTP": f"₹{entry_ltp:.2f} → Fetching...",
                "P&L (₹ / %)": "-",
                "Recommendation": "Check Market Feed",
                "Rationale": "Unable to fetch live option LTP",
            }

        pnl_pts = round(live_ltp - entry_ltp, 2)
        pnl_pct = round((pnl_pts / entry_ltp) * 100.0, 1) if entry_ltp > 0 else 0.0
        pnl_rs = round(pnl_pts * qty, 0)
        otm_dist = round(strike - spot_ltp, 1) if opt_type == "CE" else round(spot_ltp - strike, 1)
        hhmm = ist_now().strftime("%H:%M")

        if pnl_pct <= -25.0:
            verdict = "EXIT NOW (Hard Stop-Loss Hit)"
            reason = f"Option down {abs(pnl_pct)}% vs entry ₹{entry_ltp:.1f}; protect remaining capital."
        elif dte <= 1 and otm_dist > 150 and hhmm >= "14:45":
            verdict = "EXIT / ROLL TO NEXT EXPIRY"
            reason = f"{otm_dist:.0f} pts OTM with {dte}d expiry — severe overnight theta decay risk."
        elif opt_type == "CE" and call_wall and spot_ltp >= (call_wall - 50) and pnl_pct > 15:
            verdict = "BOOK PROFIT (At Call OI Wall)"
            reason = f"Spot approaching heavy {call_wall} CE resistance wall (+{pnl_pct}%)."
        elif opt_type == "PE" and put_wall and spot_ltp <= (put_wall + 50) and pnl_pct > 15:
            verdict = "BOOK PROFIT (At Put OI Wall)"
            reason = f"Spot approaching heavy {put_wall} PE support wall (+{pnl_pct}%)."
        elif pnl_pct >= 35.0:
            verdict = "BOOK PARTIAL / TRAIL SL TO COST"
            reason = f"Target zone reached (+{pnl_pct}%); trail SL to ₹{entry_ltp:.1f} breakeven."
        elif opt_type == "CE" and vwap_level and spot_ltp < vwap_level and otm_dist > 0:
            verdict = "TIGHT SL / CAUTION (Below VWAP)"
            reason = f"Spot ({spot_ltp:,.0f}) is below VWAP ({vwap_level:,.0f}) while {otm_dist:.0f} pts OTM."
        else:
            verdict = f"HOLD WITH SL ₹{round(live_ltp * 0.82, 1)}"
            reason = f"{'ITM' if otm_dist <= 0 else f'{otm_dist:.0f} pts OTM'} | ADX {adx:.1f} | DTE {dte}d"

        return {
            "Contract": opt["label"],
            "Spot / Strike": f"{spot_ltp:,.1f} / {strike} ({'ITM' if otm_dist <= 0 else f'{otm_dist:.0f} OTM'})",
            "Entry → Live LTP": f"₹{entry_ltp:.2f} → ₹{live_ltp:.2f}",
            "P&L (₹ / %)": f"₹{pnl_rs:+,.0f} ({pnl_pct:+.1f}%)",
            "Recommendation": verdict,
            "Rationale": reason,
        }

    def fetch_oi_context(self, underlying: str, spot_ltp: float, step: int):
        cache_key = f"oi_{underlying}"
        now_ts = time.time()
        if cache_key in self._oi_cache and (now_ts - self._oi_cache[cache_key][0]) < 150:
            return self._oi_cache[cache_key][1]

        default_oi = {"pcr": 1.0, "call_wall": None, "put_wall": None, "max_call_oi": 0, "max_put_oi": 0}
        if self.is_rate_limited() or self._opt_df is None or self._opt_df.empty:
            return self._oi_cache.get(cache_key, (0, default_oi))[1]

        today_dt = pd.Timestamp(ist_today())
        atm = round(spot_ltp / step) * step
        strikes = [atm + (k * step) for k in range(-5, 6)]

        sub = self._opt_df[
            (self._opt_df["name"] == underlying)
            & (self._opt_df["clean_strike"].isin(strikes))
            & (self._opt_df["expiry_dt"] >= today_dt)
        ].sort_values("expiry_dt")

        if sub.empty:
            return default_oi

        nearest_exp = sub.iloc[0]["expiry_dt"]
        chain_df = sub[sub["expiry_dt"] == nearest_exp]
        if chain_df.empty:
            return default_oi

        exch_seg = str(chain_df.iloc[0]["exch_seg"])
        tok_meta = {}
        for _, r in chain_df.iterrows():
            opt_t = "CE" if str(r["symbol"]).endswith("CE") else ("PE" if str(r["symbol"]).endswith("PE") else "")
            if opt_t:
                tok_meta[str(r["token"])] = (int(r["clean_strike"]), opt_t)

        if not tok_meta:
            return default_oi

        self._throttle(1.1)
        try:
            res = self.smart_api.getMarketData("FULL", {exch_seg: list(tok_meta.keys())})
            if res and res.get("errorcode") == "AB1021":
                self._mark_rate_limited()
                return self._oi_cache.get(cache_key, (0, default_oi))[1]
            if not res or not res.get("status") or not res.get("data"):
                return default_oi

            call_oi_by_strike, put_oi_by_strike = {}, {}
            total_call_oi, total_put_oi = 0, 0

            for item in res["data"].get("fetched", []):
                tok = str(item.get("symbolToken"))
                oi_val = int(item.get("opnInterest", 0) or 0)
                if tok in tok_meta:
                    st_val, o_type = tok_meta[tok]
                    if o_type == "CE":
                        call_oi_by_strike[st_val] = call_oi_by_strike.get(st_val, 0) + oi_val
                        total_call_oi += oi_val
                    else:
                        put_oi_by_strike[st_val] = put_oi_by_strike.get(st_val, 0) + oi_val
                        total_put_oi += oi_val

            pcr = round(total_put_oi / total_call_oi, 2) if total_call_oi > 0 else 1.0
            call_wall = max(call_oi_by_strike, key=call_oi_by_strike.get) if call_oi_by_strike else None
            put_wall = max(put_oi_by_strike, key=put_oi_by_strike.get) if put_oi_by_strike else None

            ctx = {
                "pcr": pcr,
                "call_wall": call_wall,
                "put_wall": put_wall,
                "max_call_oi": call_oi_by_strike.get(call_wall, 0) if call_wall else 0,
                "max_put_oi": put_oi_by_strike.get(put_wall, 0) if put_wall else 0,
            }
            self._oi_cache[cache_key] = (now_ts, ctx)
            return ctx
        except Exception:
            return self._oi_cache.get(cache_key, (0, default_oi))[1]

    def get_futures_vwap(self, underlying: str, fallback_spot: float):
        now_ts = time.time()
        if underlying in self._vwap_cache and (now_ts - self._vwap_cache[underlying][0]) < 300:
            return self._vwap_cache[underlying][1]

        now_hhmm = ist_now().strftime("%H:%M")
        if not ("09:15" <= now_hhmm <= "15:45") or self.is_rate_limited():
            return self._vwap_cache.get(underlying, (0, None))[1]

        if self._fut_df is None or self._fut_df.empty:
            return None
        today_dt = pd.Timestamp(ist_today())
        sub = self._fut_df[
            (self._fut_df["name"] == underlying) & (self._fut_df["expiry_dt"] >= today_dt)
        ].sort_values("expiry_dt")
        if sub.empty:
            return None

        fut_row = sub.iloc[0]
        fut_df = self.fetch_historical_candles(
            str(fut_row["exch_seg"]), str(fut_row["token"]), interval="FIVE_MINUTE", days=4, cache_ttl=300
        )
        if fut_df.empty:
            cached_val = self._vwap_cache.get(underlying, (0, None))[1]
            self._vwap_cache[underlying] = (now_ts - 180, cached_val)
            return cached_val

        today_str = fut_df.iloc[-1]["timestamp"].strftime("%Y-%m-%d")
        t_df = fut_df[fut_df["timestamp"].dt.strftime("%Y-%m-%d") == today_str].copy()
        if t_df.empty or t_df["volume"].sum() <= 0:
            return self._vwap_cache.get(underlying, (0, None))[1]

        typical_px = (t_df["high"] + t_df["low"] + t_df["close"]) / 3.0
        fut_vwap = float((typical_px * t_df["volume"]).sum() / t_df["volume"].sum())
        fut_ltp = float(t_df.iloc[-1]["close"])
        vwap_val = round(fallback_spot - (fut_ltp - fut_vwap), 2)
        self._vwap_cache[underlying] = (now_ts, vwap_val)
        return vwap_val

    def get_session_regime(self, hhmm: str):
        today_dt = ist_today()
        today_str = today_dt.strftime("%Y-%m-%d")
        if today_dt.weekday() >= 5:
            return {"name": "WEEKEND — MARKET CLOSED", "score": 0, "allow_new": False}
        if today_str in self.holidays:
            return {"name": f"HOLIDAY ({self.holidays[today_str]})", "score": 0, "allow_new": False}

        if "09:00" <= hhmm <= "09:14":
            return {"name": "PRE-OPEN AUCTION (9:00-9:15 AM)", "score": 5, "allow_new": False}
        elif "09:15" <= hhmm <= "09:19":
            return {"name": "OPENING VOLATILITY (Wait till 9:20 AM)", "score": 5, "allow_new": False}
        elif "09:20" <= hhmm <= "11:30":
            return {"name": "PRIME MORNING", "score": 15, "allow_new": True}
        elif "11:31" <= hhmm <= "13:20":
            return {"name": "LUNCH CHOP", "score": 5, "allow_new": True}
        elif "13:21" <= hhmm <= "15:14":
            return {"name": "PRIME AFTERNOON", "score": 15, "allow_new": True}
        elif "15:15" <= hhmm <= "15:29":
            return {"name": "PRE-CAS VWAP / EXPIRY SETTLEMENT (3:15-3:30 PM)", "score": 5, "allow_new": False}
        elif "15:30" <= hhmm <= "15:45":
            return {"name": "CAS / F&O EXTENDED CLOSE (3:30-3:45 PM)", "score": 0, "allow_new": False}
        else:
            return {"name": "MARKET CLOSED", "score": 0, "allow_new": False}

    def fetch_historical_candles(self, exchange: str, token: str, interval="FIVE_MINUTE", days=5, cache_ttl=180):
        cache_key = f"{exchange}_{token}_{interval}"
        now_ts = time.time()

        if cache_key in self._cache:
            cached_ts, cached_df = self._cache[cache_key]
            if (now_ts - cached_ts) < cache_ttl and not cached_df.empty:
                return cached_df.copy()

        if self.is_rate_limited():
            if cache_key in self._cache:
                return self._cache[cache_key][1].copy()
            return pd.DataFrame()

        effective_days = max(days, 10) if interval == "FIVE_MINUTE" else days
        to_date = ist_now()
        from_date = to_date - datetime.timedelta(days=effective_days)
        params = {
            "exchange": exchange,
            "symboltoken": token,
            "interval": interval,
            "fromdate": from_date.strftime("%Y-%m-%d 09:15"),
            "todate": to_date.strftime("%Y-%m-%d %H:%M"),
        }

        self._throttle(2.0)
        try:
            res = self.smart_api.getCandleData(params)
            if res and res.get("errorcode") == "AB1021":
                self._mark_rate_limited(30.0)
            elif res and res.get("status") and res.get("data"):
                df = pd.DataFrame(res["data"], columns=["timestamp", "open", "high", "low", "close", "volume"])
                df["timestamp"] = pd.to_datetime(df["timestamp"])
                for col in ["open", "high", "low", "close", "volume"]:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
                df = df.dropna().reset_index(drop=True)
                self._cache[cache_key] = (now_ts, df)
                self._save_disk_cache()
                return df.copy()
        except Exception as e:
            print(f"[CANDLE FETCH WARN {token}] {e}")

        if cache_key in self._cache:
            return self._cache[cache_key][1].copy()
        return pd.DataFrame()

    def start_websocket(self):
        if self.ws_running:
            return
        self.ws_running = True

        nse_tokens = ["99926000", "99926009"] + [s["token"] for s in LARGE_CAP_FO]
        for item in SWING_FO_UNIVERSE:
            tok = str(self._eq_map.get(item["name"], ""))
            if tok:
                nse_tokens.append(tok)

        bse_tokens = ["99919000"]
        token_list = [
            {"exchangeType": 1, "tokens": list(set(nse_tokens))},
            {"exchangeType": 3, "tokens": bse_tokens},
        ]

        sws = SmartWebSocketV2(self.auth_token, API_KEY, CLIENT_CODE, self.feed_token)

        def on_open(wsapp):
            sws.subscribe("live_dashboard_feed", 1, token_list)

        def on_data(wsapp, message):
            token = str(message.get("token"))
            ltp = message.get("last_traded_price", 0) / 100.0
            if ltp > 0:
                with self.lock:
                    self.live_ltp[token] = ltp

        def on_error(wsapp, error):
            print(f"[WS ERROR] {error}")

        sws.on_open = on_open
        sws.on_data = on_data
        sws.on_error = on_error

        t = threading.Thread(target=sws.connect, daemon=True)
        t.start()

    def analyze_index(self, index_name: str):
        cfg = INDICES[index_name]
        df = self.fetch_historical_candles(cfg["exchange"], cfg["token"], interval="FIVE_MINUTE", days=5, cache_ttl=180)
        if df.empty or len(df) < 30:
            return None

        now_dt = ist_now()
        now_hhmm = now_dt.strftime("%H:%M")
        today_str = now_dt.strftime("%Y-%m-%d")
        is_live_session = (
            now_dt.weekday() < 5
            and today_str not in self.holidays
            and "09:15" <= now_hhmm <= "15:45"
        )

        with self.lock:
            current_ltp = self.live_ltp.get(cfg["token"], df.iloc[-1]["close"])

        last_bar_date = df.iloc[-1]["timestamp"].strftime("%Y-%m-%d")
        if is_live_session and last_bar_date == today_str:
            df.loc[df.index[-1], "close"] = current_ltp
            df.loc[df.index[-1], "high"] = max(df.iloc[-1]["high"], current_ltp)
            df.loc[df.index[-1], "low"] = min(df.iloc[-1]["low"], current_ltp)

        df["ema9"] = ta.ema(df["close"], length=9)
        df["ema21"] = ta.ema(df["close"], length=21)
        df["rsi"] = ta.rsi(df["close"], length=14)
        adx_df = ta.adx(df["high"], df["low"], df["close"], length=14)
        df["adx"] = adx_df["ADX_14"] if adx_df is not None else 20.0
        df["atr"] = ta.atr(df["high"], df["low"], df["close"], length=14)
        df = df.dropna().reset_index(drop=True)

        def to_chart_ts(dt):
            if dt.tzinfo is not None:
                dt = dt.tz_convert("Asia/Kolkata")
            return int(calendar.timegm(dt.timetuple()))

        df["ist_ts"] = df["timestamp"].apply(to_chart_ts)
        df["date_str"] = df["timestamp"].dt.strftime("%Y-%m-%d")
        df["hhmm"] = df["timestamp"].dt.strftime("%H:%M")

        or_high_map, or_low_map = {}, {}
        for d_str, grp in df.groupby("date_str"):
            first_bar = grp.iloc[0]
            or_high_map[d_str] = float(first_bar["high"])
            or_low_map[d_str] = float(first_bar["low"])

        markers = []
        trade_log = []
        position = None
        entry_price = 0.0
        entry_time = ""
        peak_price = 0.0
        dynamic_sl = None
        adverse_streak = 0
        last_exit_idx = -10
        last_exit_reason = ""

        for i in range(1, len(df)):
            row = df.iloc[i]
            prev = df.iloc[i - 1]
            ts = int(row["ist_ts"])
            time_str = row["timestamp"].strftime("%d %b %H:%M")
            hhmm = row["hhmm"]
            d_str = row["date_str"]

            if d_str != prev["date_str"]:
                position = None
                dynamic_sl = None
                peak_price = 0.0
                adverse_streak = 0

            if position == "CE":
                # Update trailing peak and dynamic SL (ratchets upward only)
                peak_price = max(peak_price, float(row["high"]))
                atr_val = float(row["atr"])
                trail_sl = peak_price - (1.3 * atr_val)
                if (peak_price - entry_price) >= (1.0 * atr_val):
                    trail_sl = max(trail_sl, entry_price)
                dynamic_sl = max(dynamic_sl, trail_sl) if dynamic_sl is not None else trail_sl

                # Count consecutive dip (red) candles
                if row["close"] < row["open"]:
                    adverse_streak += 1
                else:
                    adverse_streak = 0

                exit_reason = None
                if adverse_streak >= MAX_ADVERSE_CANDLES:
                    exit_reason = f"EXIT ({MAX_ADVERSE_CANDLES} Dip Candles)"
                elif row["close"] < dynamic_sl:
                    exit_reason = "EXIT (Dynamic SL Hit)"
                elif row["close"] < row["ema9"]:
                    exit_reason = "EXIT (Below EMA9)"

                if exit_reason:
                    pts = round(row["close"] - entry_price, 2)
                    markers.append({"time": ts, "position": "aboveBar", "color": "#ff9800", "shape": "arrowDown", "text": "EXIT"})
                    trade_log.append({
                        "Index": index_name,
                        "Entry Time": entry_time,
                        "Exit Time": time_str,
                        "Type": "CE",
                        "Entry": round(entry_price, 2),
                        "Exit": round(row["close"], 2),
                        "Index Pts": pts,
                        "Reason": exit_reason,
                    })
                    position = None
                    dynamic_sl = None
                    peak_price = 0.0
                    adverse_streak = 0
                    last_exit_idx = i
                    last_exit_reason = exit_reason

            elif position == "PE":
                # Update trailing trough and dynamic SL (ratchets downward only)
                peak_price = min(peak_price, float(row["low"]))
                atr_val = float(row["atr"])
                trail_sl = peak_price + (1.3 * atr_val)
                if (entry_price - peak_price) >= (1.0 * atr_val):
                    trail_sl = min(trail_sl, entry_price)
                dynamic_sl = min(dynamic_sl, trail_sl) if dynamic_sl is not None else trail_sl

                # Count consecutive up (green) candles
                if row["close"] > row["open"]:
                    adverse_streak += 1
                else:
                    adverse_streak = 0

                exit_reason = None
                if adverse_streak >= MAX_ADVERSE_CANDLES:
                    exit_reason = f"EXIT ({MAX_ADVERSE_CANDLES} Up Candles)"
                elif row["close"] > dynamic_sl:
                    exit_reason = "EXIT (Dynamic SL Hit)"
                elif row["close"] > row["ema9"]:
                    exit_reason = "EXIT (Above EMA9)"

                if exit_reason:
                    pts = round(entry_price - row["close"], 2)
                    markers.append({"time": ts, "position": "belowBar", "color": "#ff9800", "shape": "arrowUp", "text": "EXIT"})
                    trade_log.append({
                        "Index": index_name,
                        "Entry Time": entry_time,
                        "Exit Time": time_str,
                        "Type": "PE",
                        "Entry": round(entry_price, 2),
                        "Exit": round(row["close"], 2),
                        "Index Pts": pts,
                        "Reason": exit_reason,
                    })
                    position = None
                    dynamic_sl = None
                    peak_price = 0.0
                    adverse_streak = 0
                    last_exit_idx = i
                    last_exit_reason = exit_reason

            if position is None and (i - last_exit_idx) >= 3 and "09:20" <= hhmm <= "15:14":
                ema_spread = abs(row["ema9"] - row["ema21"])
                is_lunch = "11:31" <= hhmm <= "13:20"
                min_adx = 20 if is_lunch else 18
                trend_ok = (row["adx"] > min_adx or (row["adx"] > 15 and row["adx"] > prev["adx"])) and (
                    ema_spread > 0.22 * row["atr"]
                )

                is_morning_window = "09:20" <= hhmm <= "10:15"
                or_bull = is_morning_window and row["close"] > or_high_map[d_str] and row["ema9"] > row["ema21"] and row["rsi"] > 56
                or_bear = is_morning_window and row["close"] < or_low_map[d_str] and row["ema9"] < row["ema21"] and row["rsi"] < 44

                bull_cross = trend_ok and prev["ema9"] <= prev["ema21"] and row["ema9"] > row["ema21"] and 54 <= row["rsi"] <= 78
                bull_break = trend_ok and row["ema9"] > row["ema21"] and prev["close"] <= prev["ema9"] and row["close"] > row["ema9"] and 56 <= row["rsi"] <= 78
                bear_cross = trend_ok and prev["ema9"] >= prev["ema21"] and row["ema9"] < row["ema21"] and 22 <= row["rsi"] <= 46
                bear_break = trend_ok and row["ema9"] < row["ema21"] and prev["close"] >= prev["ema9"] and row["close"] < row["ema9"] and 22 <= row["rsi"] <= 44

                swing_high_6 = df.iloc[max(0, i - 6):i]["high"].max()
                swing_low_6 = df.iloc[max(0, i - 6):i]["low"].min()
                bull_cont = trend_ok and row["ema9"] > row["ema21"] and row["close"] > row["ema9"] and row["close"] > swing_high_6 and 55 <= row["rsi"] <= 78
                bear_cont = trend_ok and row["ema9"] < row["ema21"] and row["close"] < row["ema9"] and row["close"] < swing_low_6 and 22 <= row["rsi"] <= 45

                if or_bull or bull_cross or bull_break or bull_cont:
                    position = "CE"
                    entry_price = float(row["close"])
                    entry_time = time_str
                    peak_price = float(row["high"])
                    dynamic_sl = entry_price - (1.3 * float(row["atr"]))
                    adverse_streak = 0
                    markers.append({"time": ts, "position": "belowBar", "color": "#00e676", "shape": "arrowUp", "text": "CE"})
                elif or_bear or bear_cross or bear_break or bear_cont:
                    position = "PE"
                    entry_price = float(row["close"])
                    entry_time = time_str
                    peak_price = float(row["low"])
                    dynamic_sl = entry_price + (1.3 * float(row["atr"]))
                    adverse_streak = 0
                    markers.append({"time": ts, "position": "aboveBar", "color": "#ff1744", "shape": "arrowDown", "text": "PE"})

        latest = df.iloc[-1]
        spot_ltp = float(latest["close"])
        step = cfg["step"]
        atm_strike = round(spot_ltp / step) * step

        oi_ctx = self.fetch_oi_context(cfg["underlying"], spot_ltp, step)
        vwap_level = self.get_futures_vwap(cfg["underlying"], spot_ltp)
        session_info = self.get_session_regime(now_hhmm)
        cas_info = self.get_cas_status(cfg["exchange"], cfg["token"])
        cas_ref = cas_info["ref_price"]

        conf_score = 0
        conf_reasons = []

        ema_spread = abs(latest["ema9"] - latest["ema21"])
        if latest["adx"] >= 22 and ema_spread > 0.25 * latest["atr"]:
            conf_score += 30
            conf_reasons.append("Strong Trend")
        elif latest["adx"] >= 17 and ema_spread > 0.20 * latest["atr"]:
            conf_score += 20
            conf_reasons.append("Moderate Trend")
        else:
            conf_score += 5

        if vwap_level is not None:
            if (position == "CE" and spot_ltp > vwap_level) or (position == "PE" and spot_ltp < vwap_level):
                conf_score += 20
                conf_reasons.append("VWAP Aligned")
            elif position is None:
                conf_score += 10
            else:
                conf_reasons.append("Against VWAP")
        else:
            conf_score += 12

        if cas_ref is not None:
            if (position == "CE" and spot_ltp > cas_ref) or (position == "PE" and spot_ltp < cas_ref):
                conf_score += 8
                conf_reasons.append(f"CAS Ref Aligned ({cas_ref})")
            elif position in ("CE", "PE"):
                conf_score -= 8
                conf_reasons.append(f"Against CAS Ref ({cas_ref})")

        call_wall = oi_ctx["call_wall"]
        put_wall = oi_ctx["put_wall"]
        pcr = oi_ctx["pcr"]
        oi_blocked = False
        wall_warning = ""

        if position == "CE":
            entry_dist_wall = (call_wall - entry_price) if call_wall else 9999
            spot_dist_wall = (call_wall - spot_ltp) if call_wall else 9999
            if call_wall and 0 <= entry_dist_wall <= (0.6 * step):
                oi_blocked = True
                conf_reasons.append(f"Blocked by {call_wall} CE OI Wall")
            else:
                conf_score += 15
                if pcr >= 1.05:
                    conf_score += 10
                    conf_reasons.append(f"Bullish PCR {pcr}")
                if call_wall and 0 <= spot_dist_wall <= (0.6 * step):
                    wall_warning = f" • ⚠️ Near Call Wall {call_wall}"
        elif position == "PE":
            entry_dist_wall = (entry_price - put_wall) if put_wall else 9999
            spot_dist_wall = (spot_ltp - put_wall) if put_wall else 9999
            if put_wall and 0 <= entry_dist_wall <= (0.6 * step):
                oi_blocked = True
                conf_reasons.append(f"Blocked by {put_wall} PE OI Wall")
            else:
                conf_score += 15
                if pcr <= 0.95:
                    conf_score += 10
                    conf_reasons.append(f"Bearish PCR {pcr}")
                if put_wall and 0 <= spot_dist_wall <= (0.6 * step):
                    wall_warning = f" • ⚠️ Near Put Wall {put_wall}"
        else:
            conf_score += 15

        conf_score += session_info["score"]
        conf_reasons.append(session_info["name"])

        if (position == "CE" and self._breadth_score > 0.15) or (position == "PE" and self._breadth_score < -0.15):
            conf_score += 10
            conf_reasons.append("Breadth Confirmed")
        elif position is None:
            conf_score += 5

        conf_score = min(100, max(0, conf_score))
        grade = "A" if conf_score >= 75 else ("B" if conf_score >= 55 else "C")

        opt_entry, opt_sl, opt_tgt, opt_lot, opt_cost = None, None, None, 0, "-"
        short_signal = "WAIT"
        streak_note = ""

        locked_strike = round(entry_price / step) * step if position in ("CE", "PE") else atm_strike
        just_entered = bool(
            position in ("CE", "PE")
            and markers
            and markers[-1]["time"] == int(latest["ist_ts"])
            and markers[-1]["text"] == position
        )

        if not session_info["allow_new"] and position is None:
            action = "NO NEW ENTRIES"
            short_signal = "WAIT / NO NEW ENTRIES"
            strike_hint = f"{session_info['name']}"
            sl_level, target_level = None, None
        elif position == "CE" and oi_blocked and just_entered:
            action = "BLOCKED (OI WALL)"
            short_signal = "WAIT (At Call OI Wall)"
            strike_hint = f"Heavy Call Resistance @ {call_wall}"
            sl_level, target_level = None, None
        elif position == "PE" and oi_blocked and just_entered:
            action = "BLOCKED (OI WALL)"
            short_signal = "WAIT (At Put OI Wall)"
            strike_hint = f"Heavy Put Support @ {put_wall}"
            sl_level, target_level = None, None
        elif position == "CE":
            if adverse_streak >= 2:
                streak_note = f" • ⚠️ {adverse_streak}/{MAX_ADVERSE_CANDLES} Dip Candles"
            action = (
                f"BUY CE [Grade {grade} • {conf_score}%]"
                if just_entered
                else f"HOLD CE [Grade {grade} • {conf_score}%]{wall_warning}{streak_note}"
            )
            short_signal = "BUY CE" if just_entered else "HOLD CE"
            opt = self.get_option_details(cfg["underlying"], locked_strike, "CE")
            if opt["dte"] == 0:
                opt = self.get_option_details(cfg["underlying"], locked_strike - step, "CE")
            strike_hint = opt["label"]
            sl_level = round(dynamic_sl, 2) if dynamic_sl is not None else round(entry_price - 1.3 * latest["atr"], 2)
            target_level = round(entry_price + 2.5 * latest["atr"], 2)

            live_prem = self.fetch_live_option_ltp(opt["exch_seg"], opt["token"])
            if live_prem > 0:
                track_key = f"{index_name}_{opt['token']}_{entry_time}"
                dyn_opt_sl, _ = self._compute_dynamic_option_sl(track_key, live_prem, adverse_streak)
                opt_entry = round(live_prem, 2)
                opt_sl = dyn_opt_sl
                opt_tgt = round(live_prem * 1.35, 2)
                opt_lot = opt["lotsize"]
                opt_cost = f"₹{live_prem * opt_lot:,.0f}"
        elif position == "PE":
            if adverse_streak >= 2:
                streak_note = f" • ⚠️ {adverse_streak}/{MAX_ADVERSE_CANDLES} Up Candles"
            action = (
                f"BUY PE [Grade {grade} • {conf_score}%]"
                if just_entered
                else f"HOLD PE [Grade {grade} • {conf_score}%]{wall_warning}{streak_note}"
            )
            short_signal = "BUY PE" if just_entered else "HOLD PE"
            opt = self.get_option_details(cfg["underlying"], locked_strike, "PE")
            if opt["dte"] == 0:
                opt = self.get_option_details(cfg["underlying"], locked_strike + step, "PE")
            strike_hint = opt["label"]
            sl_level = round(dynamic_sl, 2) if dynamic_sl is not None else round(entry_price + 1.3 * latest["atr"], 2)
            target_level = round(entry_price - 2.5 * latest["atr"], 2)

            live_prem = self.fetch_live_option_ltp(opt["exch_seg"], opt["token"])
            if live_prem > 0:
                track_key = f"{index_name}_{opt['token']}_{entry_time}"
                dyn_opt_sl, _ = self._compute_dynamic_option_sl(track_key, live_prem, adverse_streak)
                opt_entry = round(live_prem, 2)
                opt_sl = dyn_opt_sl
                opt_tgt = round(live_prem * 1.35, 2)
                opt_lot = opt["lotsize"]
                opt_cost = f"₹{live_prem * opt_lot:,.0f}"
        else:
            is_chop = latest["adx"] < 18 and ema_spread <= 0.22 * latest["atr"]
            just_exited = bool(markers and markers[-1]["time"] == int(latest["ist_ts"]) and markers[-1]["text"] == "EXIT")
            if just_exited:
                action = f"EXIT SIGNAL NOW ({last_exit_reason})" if last_exit_reason else "EXIT SIGNAL NOW"
                short_signal = "EXIT NOW (Close Trade)"
                strike_hint = last_exit_reason or "EMA9 / Dynamic SL / Candle Exit"
            else:
                action = "WAIT / NO TRADE" if is_chop else "FLAT / SCANNING"
                short_signal = "WAIT (Sideways)" if is_chop else "FLAT (Scanning)"
                strike_hint = "Sideways Chop" if is_chop else "Waiting for Clean Breakout"
            sl_level, target_level = None, None

        slope = (latest["ema9"] - df.iloc[-4]["ema9"]) / 3.0
        last_ts = int(latest["ist_ts"])
        proj_mid = [{"time": last_ts, "value": round(spot_ltp, 2)}]
        proj_upper = [{"time": last_ts, "value": round(spot_ltp, 2)}]
        proj_lower = [{"time": last_ts, "value": round(spot_ltp, 2)}]

        for step_idx in range(1, 7):
            future_ts = last_ts + (step_idx * 300)
            mid_val = spot_ltp + (slope * step_idx)
            band = latest["atr"] * 1.1 * ((step_idx / 6.0) ** 0.5)
            proj_mid.append({"time": future_ts, "value": round(float(mid_val), 2)})
            proj_upper.append({"time": future_ts, "value": round(float(mid_val + band), 2)})
            proj_lower.append({"time": future_ts, "value": round(float(mid_val - band), 2)})

        unique_dates = sorted(df["date_str"].unique())
        if len(unique_dates) >= 2:
            prev_day, curr_day = unique_dates[-2], unique_dates[-1]
            view_mask = ((df["date_str"] == prev_day) & (df["hhmm"] >= "15:00")) | (df["date_str"] == curr_day)
            view_df = df[view_mask].reset_index(drop=True)
            min_view_ts = int(view_df["ist_ts"].min()) if not view_df.empty else 0
            view_markers = [m for m in markers if m["time"] >= min_view_ts]
            curr_day_prefix = df[df["date_str"] == curr_day].iloc[0]["timestamp"].strftime("%d %b")
            view_logs = [lg for lg in trade_log if lg["Exit Time"].startswith(curr_day_prefix)]
        else:
            view_df = df.tail(80).reset_index(drop=True)
            view_markers = markers
            view_logs = trade_log

        return {
            "df": view_df,
            "markers": view_markers,
            "trade_log": view_logs,
            "ltp": round(spot_ltp, 2),
            "rsi": round(latest["rsi"], 1),
            "adx": round(latest["adx"], 1),
            "atr": round(latest["atr"], 2),
            "vwap": vwap_level,
            "cas_phase": cas_info["phase"],
            "cas_ref": cas_ref,
            "pcr": pcr,
            "call_wall": call_wall,
            "put_wall": put_wall,
            "session_name": session_info["name"],
            "conf_score": conf_score,
            "grade": grade,
            "conf_reasons": " • ".join(conf_reasons),
            "short_signal": short_signal,
            "action": action,
            "strike_hint": strike_hint,
            "sl": sl_level,
            "target": target_level,
            "opt_entry": opt_entry,
            "opt_sl": opt_sl,
            "opt_tgt": opt_tgt,
            "opt_lot": opt_lot,
            "opt_cost": opt_cost,
            "adverse_streak": adverse_streak,
            "proj_mid": proj_mid,
            "proj_upper": proj_upper,
            "proj_lower": proj_lower,
        }

    def get_overnight_recommendation(self, index_name: str, analysis_data: dict):
        if not analysis_data or analysis_data["df"].empty:
            return {"Index": index_name, "Overnight Bias": "NO CARRY", "Contract": "-", "Reason": "Insufficient Data"}

        df = analysis_data["df"]
        cfg = INDICES[index_name]
        today_str = df.iloc[-1]["date_str"]
        today_df = df[df["date_str"] == today_str]

        if today_df.empty:
            return {"Index": index_name, "Overnight Bias": "NO CARRY", "Contract": "-", "Reason": "No Intraday Bars"}

        day_high = float(today_df["high"].max())
        day_low = float(today_df["low"].min())
        close_px = float(today_df.iloc[-1]["close"])
        ema9 = float(today_df.iloc[-1]["ema9"])
        ema21 = float(today_df.iloc[-1]["ema21"])
        rsi = float(today_df.iloc[-1]["rsi"])
        adx = float(today_df.iloc[-1]["adx"])
        cas_ref = analysis_data.get("cas_ref")

        if day_high == day_low:
            return {"Index": index_name, "Overnight Bias": "NO CARRY", "Contract": "-", "Reason": "Flat Range"}

        close_pos_pct = ((close_px - day_low) / (day_high - day_low)) * 100.0
        step = cfg["step"]
        atm = round(close_px / step) * step

        cas_bull_ok = (cas_ref is None) or (close_px >= cas_ref)
        cas_bear_ok = (cas_ref is None) or (close_px <= cas_ref)

        if close_pos_pct >= 82 and close_px > ema9 > ema21 and adx > 20 and 56 <= rsi <= 76 and cas_bull_ok:
            itm_strike = atm - step
            opt = self.get_option_details(cfg["underlying"], itm_strike, "CE", force_next_expiry=True)
            cas_note = f" | Above CAS Ref {cas_ref}" if cas_ref else ""
            return {
                "Index": index_name,
                "Overnight Bias": "BTST — CARRY CE",
                "Contract": opt["label"],
                "Reason": f"Strong Close ({close_pos_pct:.0f}% of Day High) | ADX {adx:.1f}{cas_note}",
            }
        elif close_pos_pct <= 18 and close_px < ema9 < ema21 and adx > 20 and 24 <= rsi <= 44 and cas_bear_ok:
            itm_strike = atm + step
            opt = self.get_option_details(cfg["underlying"], itm_strike, "PE", force_next_expiry=True)
            cas_note = f" | Below CAS Ref {cas_ref}" if cas_ref else ""
            return {
                "Index": index_name,
                "Overnight Bias": "STBT — CARRY PE",
                "Contract": opt["label"],
                "Reason": f"Weak Close ({close_pos_pct:.0f}% of Day Low) | ADX {adx:.1f}{cas_note}",
            }
        else:
            return {
                "Index": index_name,
                "Overnight Bias": "NO CARRY (Avoid Overnight Risk)",
                "Contract": "-",
                "Reason": f"Mid-Range Close ({close_pos_pct:.0f}%) / ADX {adx:.1f}",
            }

    def scan_fo_stocks(self):
        token_to_cfg = {}
        for item in LARGE_CAP_FO:
            token_to_cfg[str(item["token"])] = item
        for item in SWING_FO_UNIVERSE:
            tok = str(self._eq_map.get(item["name"], ""))
            if tok and tok not in token_to_cfg:
                token_to_cfg[tok] = item

        if not token_to_cfg or self.is_rate_limited():
            return pd.DataFrame()

        self._throttle(1.2)
        try:
            res = self.smart_api.getMarketData("FULL", {"NSE": list(token_to_cfg.keys())})
            if not res or not res.get("status") or not res.get("data"):
                return pd.DataFrame()
        except Exception:
            return pd.DataFrame()

        rows = []
        opt_tokens_to_fetch = []
        lc_pct_list = []

        for item in res["data"].get("fetched", []):
            tok = str(item.get("symbolToken"))
            cfg = token_to_cfg.get(tok)
            if not cfg:
                continue

            ltp = float(item.get("ltp", 0))
            open_px = float(item.get("open", ltp))
            day_high = float(item.get("high", ltp))
            day_low = float(item.get("low", ltp))
            pct_chg = float(item.get("percentChange", 0))
            raw_cas = item.get("referenceLimitPrice") or item.get("reference_limit_price")
            cas_ref_px = f"₹{float(raw_cas):,.2f}" if (raw_cas and float(raw_cas) > 0) else "-"

            if cfg["bucket"] == "Large-Cap":
                lc_pct_list.append(pct_chg)

            if ltp <= 0 or open_px <= 0 or day_high == day_low:
                continue

            intraday_swing_pct = ((day_high - day_low) / open_px) * 100.0
            range_pos = ((ltp - day_low) / (day_high - day_low)) * 100.0
            atm = round(ltp / cfg["step"]) * cfg["step"]

            min_swing = 0.75 if cfg["bucket"] == "Large-Cap" else 1.40

            if intraday_swing_pct >= min_swing and pct_chg >= 0.75 and range_pos >= 70:
                bias = "BUY CE"
                opt = self.get_option_details(cfg["name"], atm, "CE")
            elif intraday_swing_pct >= min_swing and pct_chg <= -0.75 and range_pos <= 30:
                bias = "BUY PE"
                opt = self.get_option_details(cfg["name"], atm, "PE")
            else:
                bias = "WATCH / FLAT"
                opt = {"label": "-", "token": None, "lotsize": 0}

            if opt.get("token"):
                opt_tokens_to_fetch.append(opt["token"])

            rows.append({
                "Category": cfg["bucket"],
                "Stock": cfg["name"],
                "LTP (₹)": round(ltp, 2),
                "CAS Ref (₹)": cas_ref_px,
                "Day %": round(pct_chg, 2),
                "Intraday Swing %": round(intraday_swing_pct, 2),
                "Range Strength %": round(range_pos, 1),
                "Signal": bias,
                "Monthly Option Contract": opt["label"],
                "_opt_token": opt.get("token"),
                "_lotsize": opt.get("lotsize", 0),
            })

        if lc_pct_list:
            self._breadth_score = sum(lc_pct_list) / len(lc_pct_list)

        opt_ltp_map = {}
        if opt_tokens_to_fetch and not self.is_rate_limited():
            self._throttle(1.2)
            try:
                opt_res = self.smart_api.getMarketData("LTP", {"NFO": list(set(opt_tokens_to_fetch))})
                if opt_res and opt_res.get("status") and opt_res.get("data"):
                    for o_item in opt_res["data"].get("fetched", []):
                        opt_ltp_map[str(o_item.get("symbolToken"))] = float(o_item.get("ltp", 0))
            except Exception:
                pass

        final_rows = []
        for r in rows:
            o_tok = r.pop("_opt_token")
            lot = r.pop("_lotsize")
            prem = opt_ltp_map.get(o_tok, 0.0) if o_tok else 0.0
            r["Option LTP (₹)"] = f"₹{prem:,.2f}" if prem > 0 else "-"
            r["Lot Size"] = str(lot) if lot > 0 else "-"
            r["1-Lot Cost (₹)"] = f"₹{prem * lot:,.0f}" if (prem > 0 and lot > 0) else "-"
            final_rows.append(r)

        df_out = pd.DataFrame(final_rows)
        if not df_out.empty:
            df_out = df_out.sort_values(by="Intraday Swing %", ascending=False).reset_index(drop=True)
        return df_out