import time
import datetime
import pandas as pd
import streamlit as st

try:
    import yfinance as yf
    HAS_YF = True
except ImportError:
    HAS_YF = False

from signal_engine import INDICES


class HighRiskOTMModule:
    def __init__(self, engine):
        self.engine = engine
        self._global_cache = (0.0, {})
        self._vix_cache = (0.0, None)

    def fetch_india_vix(self):
        now_ts = time.time()
        if (now_ts - self._vix_cache[0]) < 120 and self._vix_cache[1] is not None:
            return self._vix_cache[1]

        self.engine._throttle(1.1)
        try:
            res = self.engine.smart_api.getMarketData("LTP", {"NSE": ["99926017"]})
            if res and res.get("status") and res.get("data"):
                fetched = res["data"].get("fetched", [])
                if fetched:
                    vix_val = round(float(fetched[0].get("ltp", 0.0)), 2)
                    if vix_val > 0:
                        self._vix_cache = (now_ts, vix_val)
                        return vix_val
        except Exception:
            pass
        return self._vix_cache[1]

    def fetch_global_cues(self):
        now_ts = time.time()
        if (now_ts - self._global_cache[0]) < 600 and self._global_cache[1]:
            return self._global_cache[1]

        cues = {}
        if not HAS_YF:
            return cues

        tickers = {"S&P 500": "^GSPC", "Nasdaq": "^IXIC", "Brent Crude": "BZ=F", "USD/INR": "INR=X"}
        try:
            data = yf.download(list(tickers.values()), period="5d", interval="1d", progress=False)["Close"]
            for label, sym in tickers.items():
                if sym in data.columns:
                    col = data[sym].dropna()
                    if len(col) >= 2:
                        last_c = float(col.iloc[-1])
                        prev_c = float(col.iloc[-2])
                        chg_pct = ((last_c - prev_c) / prev_c) * 100.0
                        cues[label] = {"price": round(last_c, 2), "chg_pct": round(chg_pct, 2)}
            self._global_cache = (now_ts, cues)
        except Exception:
            pass
        return cues

    def _estimate_greeks_and_exit(self, spot: float, strike: int, opt_type: str, prem: float, dte: int, atr: float, call_wall, put_wall):
        dte_eff = max(1, dte if dte is not None else 1)
        dist = abs(strike - spot)
        moneyness_steps = dist / max(1.0, spot * 0.002)

        est_delta = round(max(0.14, 0.50 - (0.065 * moneyness_steps)), 2)
        daily_theta_pct = round(min(45.0, (18.0 / dte_eff) + (2.5 * moneyness_steps)), 1)
        daily_theta_rs = round(prem * (daily_theta_pct / 100.0), 2)

        if dte_eff <= 1:
            sl_pct, time_stop_mins = 0.22, 20
        elif dte_eff <= 3:
            sl_pct, time_stop_mins = 0.28, 30
        else:
            sl_pct, time_stop_mins = 0.35, 45

        opt_sl = round(prem * (1.0 - sl_pct), 2)
        opt_t1 = round(prem * 1.50, 2)
        opt_t2 = round(prem * 2.00, 2)
        spot_sl = round(spot - 0.9 * atr, 1) if opt_type == "CE" else round(spot + 0.9 * atr, 1)
        wall_target = call_wall if opt_type == "CE" else put_wall

        exit_rules = (
            f"1) Hard SL: ₹{opt_sl} (-{int(sl_pct*100)}%) or Spot {'<' if opt_type=='CE' else '>'} {spot_sl} | "
            f"2) Time-Stop: Exit if no +15% move in {time_stop_mins}m (Theta ~₹{daily_theta_rs}/d) | "
            f"3) Book 50% at ₹{opt_t1} (+50%) or near OI Wall {wall_target}, trail rest to ₹{prem} | "
            f"4) Square-off by 15:30 IST"
        )
        return {
            "est_delta": est_delta,
            "daily_theta_rs": daily_theta_rs,
            "opt_sl": opt_sl,
            "opt_t1": opt_t1,
            "opt_t2": opt_t2,
            "exit_rules": exit_rules,
        }

    def analyze_otm_setups(self, index_name: str, base_data: dict, otm_offset: int = 3):
        if not base_data or base_data["df"].empty:
            return None

        cfg = INDICES[index_name]
        df = base_data["df"]
        today_str = df.iloc[-1]["date_str"]
        today_df = df[df["date_str"] == today_str].reset_index(drop=True)

        spot = float(base_data["ltp"])
        step = cfg["step"]
        atm = round(spot / step) * step
        adx = float(base_data["adx"])
        rsi = float(base_data["rsi"])
        atr = float(base_data["atr"])
        vwap = base_data.get("vwap")
        pcr = float(base_data.get("pcr", 1.0))
        call_wall = base_data.get("call_wall")
        put_wall = base_data.get("put_wall")
        hhmm = datetime.datetime.now().strftime("%H:%M")

        latest = df.iloc[-1]
        ema9 = float(latest["ema9"])
        ema21 = float(latest["ema21"])
        today_open = float(today_df.iloc[0]["open"]) if not today_df.empty else spot
        intraday_chg_pct = ((spot - today_open) / today_open) * 100.0 if today_open > 0 else 0.0

        vix = self.fetch_india_vix()
        cues = self.fetch_global_cues()
        sp_chg = cues.get("S&P 500", {}).get("chg_pct", 0.0)

        if spot > ema9 > ema21 and (vwap is None or spot > vwap) and rsi >= 54:
            direction = "CE"
        elif spot < ema9 < ema21 and (vwap is None or spot < vwap) and rsi <= 46:
            direction = "PE"
        else:
            direction = "NEUTRAL"

        otm_score = 0
        reasons = []
        if direction in ("CE", "PE"):
            otm_score += 30
            reasons.append(f"Today Trend {direction} ({intraday_chg_pct:+.2f}%)")
        if adx >= 24:
            otm_score += 25
            reasons.append(f"Strong ADX {adx:.1f}")
        elif adx >= 19:
            otm_score += 12
            reasons.append(f"Moderate ADX {adx:.1f}")
        if (direction == "CE" and pcr >= 1.05) or (direction == "PE" and pcr <= 0.95):
            otm_score += 15
            reasons.append(f"PCR Aligned ({pcr})")
        if vix and vix >= 13.5:
            otm_score += 15
            reasons.append(f"VIX {vix} (Gamma Friendly)")
        if (direction == "CE" and sp_chg > 0.3) or (direction == "PE" and sp_chg < -0.3):
            otm_score += 15
            reasons.append(f"Global Cue ({sp_chg:+.2f}%)")

        target_otm_strike = (atm + otm_offset * step) if direction != "PE" else (atm - otm_offset * step)
        if direction == "CE" and call_wall and call_wall <= target_otm_strike:
            otm_score -= 25
            reasons.append(f"Call Wall @ {call_wall} Blocks {target_otm_strike} CE")
        elif direction == "PE" and put_wall and put_wall >= target_otm_strike:
            otm_score -= 25
            reasons.append(f"Put Wall @ {put_wall} Blocks {target_otm_strike} PE")

        otm_score = max(0, min(100, otm_score))

        if direction == "NEUTRAL" or hhmm >= "14:55" or hhmm < "09:20":
            signal_label = "NO OTM TRADE (Wait for Breakout)"
            side = "CE" if spot >= ema21 else "PE"
            core_strike = atm
            otm_strike = (atm + otm_offset * step) if side == "CE" else (atm - otm_offset * step)
        else:
            side = direction
            core_strike = atm
            otm_strike = (atm + otm_offset * step) if side == "CE" else (atm - otm_offset * step)
            if otm_score >= 70:
                signal_label = f"HIGH-CONVICTION LONG {side} OTM ({otm_score}%)"
            elif otm_score >= 50:
                signal_label = f"SPECULATIVE LONG {side} OTM ({otm_score}%)"
            else:
                signal_label = f"SKIP OTM — LOW GAMMA ({otm_score}%)"

        core_opt = self.engine.get_option_details(cfg["underlying"], core_strike, side, force_next_expiry=False)
        otm_opt = self.engine.get_option_details(cfg["underlying"], otm_strike, side, force_next_expiry=False)
        ltp_map = self.engine.fetch_batch_option_ltps([
            (core_opt["exch_seg"], core_opt["token"]),
            (otm_opt["exch_seg"], otm_opt["token"]),
        ])
        core_ltp = ltp_map.get(core_opt["token"], 0.0)
        otm_ltp = ltp_map.get(otm_opt["token"], 0.0)

        core_sl = round(core_ltp * 0.80, 2) if core_ltp > 0 else 0.0
        core_tgt = round(core_ltp * 1.35, 2) if core_ltp > 0 else 0.0

        greeks_exit = self._estimate_greeks_and_exit(
            spot=spot,
            strike=otm_strike,
            opt_type=side,
            prem=otm_ltp if otm_ltp > 0 else 50.0,
            dte=otm_opt["dte"],
            atr=atr,
            call_wall=call_wall,
            put_wall=put_wall,
        )

        return {
            "Index": index_name,
            "Spot LTP": f"{spot:,.2f}",
            "Today Bias": f"{direction} ({intraday_chg_pct:+.2f}%)" if direction != "NEUTRAL" else "SIDEWAYS",
            "Core Entry Strike": core_opt["label"],
            "Core LTP / SL / Tgt": f"₹{core_ltp} / ₹{core_sl} / ₹{core_tgt}" if core_ltp > 0 else "-",
            "High-Risk OTM Strike": f"{otm_opt['label']} ({otm_offset} strikes OTM)",
            "OTM Signal (80% Risk)": signal_label,
            "OTM Entry / SL / T1 / T2": (
                f"₹{otm_ltp} | SL: ₹{greeks_exit['opt_sl']} | T1: ₹{greeks_exit['opt_t1']} | T2: ₹{greeks_exit['opt_t2']}"
                if otm_ltp > 0 else "-"
            ),
            "1-Lot OTM Capital": f"₹{otm_ltp * otm_opt['lotsize']:,.0f}" if otm_ltp > 0 else "-",
            "Delta / Theta": f"Δ {greeks_exit['est_delta']} | Θ -₹{greeks_exit['daily_theta_rs']}/d",
            "Exit Criteria": greeks_exit["exit_rules"],
            "Factors": " • ".join(reasons) if reasons else "Waiting for Intraday Breakout",
        }


def render_otm_risk_tab(engine, nifty_data, sensex_data, bnf_data):
    if "otm_module" not in st.session_state:
        st.session_state.otm_module = HighRiskOTMModule(engine)

    mod = st.session_state.otm_module

    st.subheader("High-Risk OTM Option Desk (3–4 Strikes Away) & Strike-Level Exit Engine")
    st.caption(
        "Decoupled 80%-risk gamma breakout module • Combines India VIX, Global Cues, Option Chain OI Walls, PCR & DTE Theta Decay."
    )

    c1, c2, c3 = st.columns([1.2, 1.5, 3.3])
    with c1:
        otm_steps = st.radio("OTM Distance (Strikes Away)", [3, 4], index=0, horizontal=True)
    with c2:
        vix_val = mod.fetch_india_vix()
        vix_regime = (
            "Expanding (Favorable for OTM)" if (vix_val and vix_val >= 14.0)
            else ("Low / Compressed (Strict Time-Stops)" if vix_val else "Fetching...")
        )
        st.metric("India VIX", f"{vix_val}" if vix_val else "N/A", vix_regime)
    with c3:
        cues = mod.fetch_global_cues()
        if cues:
            g_cols = st.columns(len(cues))
            for idx_g, (g_name, g_val) in enumerate(cues.items()):
                with g_cols[idx_g]:
                    st.metric(g_name, f"{g_val['price']:,.2f}", f"{g_val['chg_pct']:+.2f}%")
        else:
            st.info("Install `yfinance` (`pip install yfinance`) to display live S&P 500, Nasdaq, Crude & USD/INR cues.")

    st.markdown("---")

    results = []
    for idx_name, d_obj in [("NIFTY 50", nifty_data), ("SENSEX", sensex_data), ("BANK NIFTY", bnf_data)]:
        res = mod.analyze_otm_setups(idx_name, d_obj, otm_offset=otm_steps)
        if res:
            results.append(res)

    if not results:
        st.warning("Waiting for index candle data to evaluate OTM setups...")
        return

    summary_cols = [
        "Index", "Spot LTP", "Today Bias", "Core Entry Strike", "Core LTP / SL / Tgt",
        "High-Risk OTM Strike", "OTM Signal (80% Risk)", "OTM Entry / SL / T1 / T2",
        "1-Lot OTM Capital", "Delta / Theta",
    ]
    st.markdown("### 1. Strike Recommendations & Premium Stop-Loss Matrix")
    st.dataframe(pd.DataFrame(results)[summary_cols], width="stretch", hide_index=True)

    st.markdown("### 2. Strike-Specific Exit Criteria (Intraday Movement, Expiry, Theta & PCR Rules)")
    exit_cols = ["Index", "High-Risk OTM Strike", "OTM Signal (80% Risk)", "Exit Criteria", "Factors"]
    st.dataframe(pd.DataFrame(results)[exit_cols], width="stretch", hide_index=True)