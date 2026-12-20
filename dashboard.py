import os
import sys
import time
import base64
import asyncio
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components
from streamlit_lightweight_charts import renderLightweightCharts
from signal_engine import MarketSignalEngine
from otm_risk_module import render_otm_risk_tab

if sys.platform.startswith("win"):
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

LOGO_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "jb_optionlab_logo.png")

st.set_page_config(
    page_title="JB OptionLab | Fast Real-Time Index & OTM Co-Pilot",
    page_icon=LOGO_PATH if os.path.exists(LOGO_PATH) else "📈",
    layout="wide",
)


@st.cache_resource
def get_engine():
    eng = MarketSignalEngine()
    eng.start_websocket()
    return eng


engine = get_engine()


@st.cache_data(ttl=120, show_spinner=False)
def get_cached_stock_scan():
    return engine.scan_fo_stocks()


def get_logo_html():
    if not os.path.exists(LOGO_PATH):
        return ""
    with open(LOGO_PATH, "rb") as f:
        b64 = base64.b64encode(f.read()).decode("utf-8")
    return (
        f'<img src="data:image/png;base64,{b64}" '
        f'style="height:56px;width:56px;object-fit:contain;background:#ffffff;'
        f'border-radius:10px;padding:4px;box-shadow:0 2px 8px rgba(0,0,0,0.35);" />'
    )


def play_alert_sound(alert_type: str):
    """Play a distinct browser audio buzz using Web Audio API (works on PC, Cloud & Mobile)."""
    # Entry: crisp rising double-chime | Exit: lower double-buzz warning
    freqs = [880, 1175] if alert_type == "ENTRY" else [440, 310]
    wave = "sine" if alert_type == "ENTRY" else "sawtooth"
    uid = int(time.time() * 1000)

    components.html(
        f"""
        <script>
        (function() {{
            const key = "jb_audio_{uid}";
            if (window.lastPlayed === key) return;
            window.lastPlayed = key;
            try {{
                const AudioCtx = window.parent.AudioContext || window.parent.webkitAudioContext;
                const ctx = new AudioCtx();
                if (ctx.state === "suspended") ctx.resume();

                const notes = {freqs};
                notes.forEach((freq, i) => {{
                    const osc = ctx.createOscillator();
                    const gain = ctx.createGain();
                    osc.type = "{wave}";
                    osc.frequency.setValueAtTime(freq, ctx.currentTime + i * 0.22);
                    gain.gain.setValueAtTime(0.18, ctx.currentTime + i * 0.22);
                    gain.gain.exponentialRampToValueAtTime(0.001, ctx.currentTime + i * 0.22 + 0.19);
                    osc.connect(gain);
                    gain.connect(ctx.destination);
                    osc.start(ctx.currentTime + i * 0.22);
                    osc.stop(ctx.currentTime + i * 0.22 + 0.20);
                }});
            }} catch (e) {{
                console.log("Audio blocked until user interacts with page:", e);
            }}
        }})();
        </script>
        """,
        height=0,
        width=0,
    )


def check_and_trigger_alerts(data_map: dict, enabled: bool):
    """Trigger Entry or Exit buzz only when an index transitions into a new signal."""
    if "prev_signals" not in st.session_state:
        st.session_state.prev_signals = {}

    triggered = None
    for idx_name, d in data_map.items():
        if not d:
            continue
        curr_sig = d.get("short_signal", "")
        prev_sig = st.session_state.prev_signals.get(idx_name)

        if prev_sig is not None and curr_sig != prev_sig:
            if curr_sig in ("BUY CE", "BUY PE"):
                triggered = ("ENTRY", f"{idx_name}: {curr_sig} ({d.get('strike_hint', '')})")
            elif "EXIT" in curr_sig or (
                prev_sig in ("BUY CE", "HOLD CE", "BUY PE", "HOLD PE")
                and curr_sig not in ("BUY CE", "HOLD CE", "BUY PE", "HOLD PE")
            ):
                triggered = ("EXIT", f"{idx_name}: {curr_sig}")

        st.session_state.prev_signals[idx_name] = curr_sig

    if enabled and triggered:
        alert_kind, msg = triggered
        play_alert_sound(alert_kind)
        st.toast(f"🔔 {msg}", icon="🟢" if alert_kind == "ENTRY" else "🟠")


if "chart_reset_id" not in st.session_state:
    st.session_state.chart_reset_id = 0

query_view = st.query_params.get("view", "grid")

# Top Header & Decoupled Module Launcher
h1, h2, h3, h4 = st.columns([3.8, 1.4, 1.4, 0.9])
with h1:
    st.markdown(
        f"""
        <div style="display:flex;align-items:center;gap:14px;padding:2px 0;">
            {get_logo_html()}
            <div style="display:flex;flex-direction:column;justify-content:center;height:56px;">
                <div style="font-size:26px;font-weight:700;line-height:1.1;">JB OptionLab</div>
                <div style="color:#64748b;font-size:13px;margin-top:3px;">Near Real-Time Index Entry/Exit Engine + OTM Calls Desk</div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with h2:
    if query_view != "grid":
        st.markdown(
            '<div style="padding-top:14px;"><a href="?view=grid" target="_self" '
            'style="text-decoration:none;background:#1e293b;color:#22c55e;padding:8px 14px;'
            'border-radius:6px;border:1px solid #334155;font-weight:600;">'
            '← Back to Live Index Grid</a></div>',
            unsafe_allow_html=True,
        )
    else:
        st.markdown(
            '<div style="padding-top:14px;"><a href="?view=otm" target="_blank" '
            'style="text-decoration:none;background:#1e293b;color:#f59e0b;padding:8px 14px;'
            'border-radius:6px;border:1px solid #334155;font-weight:600;">'
            'High-Risk OTM & Exit (New Tab) ↗</a></div>',
            unsafe_allow_html=True,
        )
with h3:
    st.markdown(
        '<div style="padding-top:14px;"><a href="?view=screener" target="_blank" '
        'style="text-decoration:none;background:#1e293b;color:#38bdf8;padding:8px 14px;'
        'border-radius:6px;border:1px solid #334155;font-weight:600;">'
        'Stock Screener (New Tab) ↗</a></div>',
        unsafe_allow_html=True,
    )
with h4:
    st.markdown("<div style='padding-top:8px;'></div>", unsafe_allow_html=True)
    if st.button("Force Refresh"):
        st.cache_data.clear()
        st.rerun()


def render_index_card(
    index_name: str,
    data: dict,
    show_emas: bool,
    show_forecast: bool,
    show_signals: bool,
    bar_spacing: int,
    reset_id: int,
):
    if not data:
        st.warning(f"Waiting for {index_name} data...")
        return

    action = data["action"]
    vwap_str = f"VWAP: `{data['vwap']:,.1f}`" if data.get("vwap") else "VWAP: `N/A`"
    oi_str = f"PCR: `{data['pcr']}` | PutWall: `{data['put_wall']}` | CallWall: `{data['call_wall']}`"

    if "CE" in action and "BLOCKED" not in action:
        opt_str = (
            f"Opt Entry: `₹{data['opt_entry']}` | Opt SL: `₹{data['opt_sl']}` | Opt Tgt: `₹{data['opt_tgt']}` ({data['opt_cost']})"
            if data.get("opt_entry")
            else f"Spot SL: `{data['sl']}` | Spot Tgt: `{data['target']}`"
        )
        st.success(f"**{index_name}** — `{data['ltp']:,.2f}` | **{action}** (`{data['strike_hint']}`)\n\n{opt_str} • {vwap_str} • {oi_str}")
    elif "PE" in action and "BLOCKED" not in action:
        opt_str = (
            f"Opt Entry: `₹{data['opt_entry']}` | Opt SL: `₹{data['opt_sl']}` | Opt Tgt: `₹{data['opt_tgt']}` ({data['opt_cost']})"
            if data.get("opt_entry")
            else f"Spot SL: `{data['sl']}` | Spot Tgt: `{data['target']}`"
        )
        st.error(f"**{index_name}** — `{data['ltp']:,.2f}` | **{action}** (`{data['strike_hint']}`)\n\n{opt_str} • {vwap_str} • {oi_str}")
    elif "EXIT SIGNAL" in action or "BLOCKED" in action:
        st.warning(f"**{index_name}** — `{data['ltp']:,.2f}` | **{action}** (`{data['strike_hint']}`)\n\n{vwap_str} • {oi_str}")
    else:
        st.info(f"**{index_name}** — `{data['ltp']:,.2f}` | **{action}** (`{data['strike_hint']}`)\n\nADX: `{data['adx']}` | RSI: `{data['rsi']}` • {vwap_str} • {oi_str}")

    df = data["df"]
    candles = [
        {
            "time": int(row["ist_ts"]),
            "open": float(row["open"]),
            "high": float(row["high"]),
            "low": float(row["low"]),
            "close": float(row["close"]),
        }
        for _, row in df.iterrows()
    ]

    chart_options = {
        "height": 325,
        "layout": {
            "background": {"type": "solid", "color": "#0e1117"},
            "textColor": "#cbd5e1",
            "fontSize": 11,
        },
        "grid": {
            "vertLines": {"color": "rgba(255, 255, 255, 0.04)"},
            "horzLines": {"color": "rgba(255, 255, 255, 0.04)"},
        },
        "crosshair": {"mode": 1},
        "timeScale": {
            "timeVisible": True,
            "secondsVisible": False,
            "rightOffset": 7,
            "barSpacing": bar_spacing,
            "minBarSpacing": 8,
            "fixLeftEdge": True,
            "borderColor": "rgba(255, 255, 255, 0.1)",
        },
        "rightPriceScale": {
            "autoScale": True,
            "borderColor": "rgba(255, 255, 255, 0.1)",
            "scaleMargins": {"top": 0.12, "bottom": 0.12},
        },
        "handleScroll": {"mouseWheel": True, "pressedMouseMove": True, "horzTouchDrag": True},
        "handleScale": {"axisPressedMouseMove": True, "mouseWheel": True, "pinch": True},
    }

    series = [
        {
            "type": "Candlestick",
            "data": candles,
            "options": {
                "upColor": "#26a69a",
                "downColor": "#ef5350",
                "borderVisible": False,
                "wickUpColor": "#26a69a",
                "wickDownColor": "#ef5350",
            },
            "markers": data["markers"] if show_signals else [],
        }
    ]

    if show_emas:
        ema9_line = [{"time": int(r["ist_ts"]), "value": round(float(r["ema9"]), 2)} for _, r in df.iterrows()]
        ema21_line = [{"time": int(r["ist_ts"]), "value": round(float(r["ema21"]), 2)} for _, r in df.iterrows()]
        series.append({
            "type": "Line",
            "data": ema9_line,
            "options": {"color": "#38bdf8", "lineWidth": 2, "priceLineVisible": False, "lastValueVisible": False},
        })
        series.append({
            "type": "Line",
            "data": ema21_line,
            "options": {"color": "#fb923c", "lineWidth": 2, "priceLineVisible": False, "lastValueVisible": False},
        })

    if show_forecast:
        series.append({
            "type": "Line",
            "data": data["proj_mid"],
            "options": {"color": "#c084fc", "lineWidth": 2, "lineStyle": 2, "priceLineVisible": False, "lastValueVisible": False},
        })
        series.append({
            "type": "Line",
            "data": data["proj_upper"],
            "options": {"color": "rgba(192, 132, 252, 0.45)", "lineWidth": 1, "lineStyle": 1, "priceLineVisible": False, "lastValueVisible": False},
        })
        series.append({
            "type": "Line",
            "data": data["proj_lower"],
            "options": {"color": "rgba(192, 132, 252, 0.45)", "lineWidth": 1, "lineStyle": 1, "priceLineVisible": False, "lastValueVisible": False},
        })

    renderLightweightCharts(
        [{"chart": chart_options, "series": series}],
        key=f"grid_chart_{index_name}_{show_emas}_{show_forecast}_{show_signals}_{bar_spacing}_{reset_id}",
    )


def _format_top_badge(name: str, d: dict) -> str:
    if not d:
        return f"<b>{name}:</b> Loading..."
    sig = d.get("short_signal", "WAIT")
    contract = d.get("strike_hint", "-")
    cas_ref = d.get("cas_ref")
    cas_txt = f" | CAS Ref: {cas_ref}" if cas_ref else ""
    if "CE" in sig and "SELL" not in sig:
        color = "#22c55e"
    elif "PE" in sig and "SELL" not in sig:
        color = "#ef4444"
    elif "EXIT" in sig or "SELL" in sig:
        color = "#f59e0b"
    else:
        color = "#38bdf8"
    return f"<span><b>{name}:</b> <span style='color:{color};font-weight:700;'>{sig}</span> ({contract}{cas_txt})</span>"


# =========================================================
# ROUTE 1: DECOUPLED HIGH-RISK OTM & EXIT DESK (NEW TAB)
# =========================================================
if query_view == "otm":
    nifty_data = engine.analyze_index("NIFTY 50")
    sensex_data = engine.analyze_index("SENSEX")
    bnf_data = engine.analyze_index("BANK NIFTY")
    render_otm_risk_tab(engine, nifty_data, sensex_data, bnf_data)

# =========================================================
# ROUTE 2: DECOUPLED F&O STOCK SCREENER (NEW TAB)
# =========================================================
elif query_view == "screener":
    st.subheader("F&O Stock Options Screener (Large-Cap Heavyweights + Low-Premium Swing Stocks)")
    if st.button("Scan All 28 F&O Stocks Now"):
        st.cache_data.clear()

    sdf = get_cached_stock_scan()
    if not sdf.empty:
        sub_large, sub_swing = st.tabs([
            "Heavyweight Large-Caps (10 Index Leaders)",
            "Low-Premium High-Swing F&O (18 Affordable Movers)",
        ])
        with sub_large:
            lc_df = sdf[sdf["Category"] == "Large-Cap"].drop(columns=["Category"])
            c1, c2 = st.columns(2)
            with c1:
                st.markdown("#### Bullish Large-Cap Setups (BUY CE)")
                st.dataframe(lc_df[lc_df["Signal"] == "BUY CE"], width="stretch", hide_index=True)
            with c2:
                st.markdown("#### Bearish Large-Cap Setups (BUY PE)")
                st.dataframe(lc_df[lc_df["Signal"] == "BUY PE"], width="stretch", hide_index=True)
            st.markdown("#### All 10 Heavyweight Large-Cap Stocks")
            st.dataframe(lc_df, width="stretch", hide_index=True)

        with sub_swing:
            sw_df = sdf[sdf["Category"] == "Low-Premium Swing"].drop(columns=["Category"])
            c1, c2 = st.columns(2)
            with c1:
                st.markdown("#### Bullish Intraday Swing Setups (BUY CE)")
                st.dataframe(sw_df[sw_df["Signal"] == "BUY CE"], width="stretch", hide_index=True)
            with c2:
                st.markdown("#### Bearish Intraday Swing Setups (BUY PE)")
                st.dataframe(sw_df[sw_df["Signal"] == "BUY PE"], width="stretch", hide_index=True)
            st.markdown("#### All 18 Low-Premium High-Swing Stocks")
            st.dataframe(sw_df, width="stretch", hide_index=True)

# =========================================================
# ROUTE 3: FAST MAIN SCREEN — LIVE 2x2 INDEX GRID + OTM CALLS
# =========================================================
else:
    c1, c2, c3, c4, c5, c6, c7 = st.columns([0.8, 0.8, 0.9, 1.0, 1.0, 1.2, 0.8])
    with c1:
        show_emas = st.checkbox("EMA 9/21", value=True)
    with c2:
        show_forecast = st.checkbox("30m Cone", value=True)
    with c3:
        show_signals = st.checkbox("CE/PE Arrows", value=True)
    with c4:
        refresh_sec = st.selectbox("Refresh Rate", [10, 15, 30, 0], index=0, format_func=lambda x: f"Live ({x}s)" if x > 0 else "Paused")
    with c5:
        otm_offset = st.selectbox("OTM Distance", [3, 4], index=0, format_func=lambda x: f"{x}-Strike OTM")
    with c6:
        bar_spacing = st.slider("Candle Zoom", min_value=8, max_value=24, value=14, label_visibility="collapsed")
    with c7:
        if st.button("Reset Charts"):
            st.session_state.chart_reset_id += 1
            st.rerun()

    if "audio_armed" not in st.session_state:
        st.session_state.audio_armed = True

    st.markdown(
        """
        <style>
        div[data-testid="stHorizontalBlock"] button[kind="primary"] {
            background-color: #16a34a; border-color: #15803d; color: #ffffff;
        }
        div.entry-btn button {
            background-color: #064e3b !important; border-color: #059669 !important; color: #6ee7b7 !important;
        }
        div.exit-btn button {
            background-color: #78350f !important; border-color: #d97706 !important; color: #fde68a !important;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )

    a1, a2, a3, a4 = st.columns([1.8, 1.25, 1.15, 3.8])
    with a1:
        armed_label = "✅ Sound & Screen Lock Armed" if st.session_state.audio_armed else "🔇 Audio Alerts Paused"
        if st.button(armed_label, type="primary" if st.session_state.audio_armed else "secondary", use_container_width=True):
            st.session_state.audio_armed = not st.session_state.audio_armed
            st.rerun()
        enable_audio = st.session_state.audio_armed
    with a2:
        st.markdown('<div class="entry-btn">', unsafe_allow_html=True)
        if st.button("Test Entry Chime", use_container_width=True):
            play_alert_sound("ENTRY")
            st.toast("Entry chime triggered!", icon="🟢")
        st.markdown("</div>", unsafe_allow_html=True)
    with a3:
        st.markdown('<div class="exit-btn">', unsafe_allow_html=True)
        if st.button("Test Exit Buzz", use_container_width=True):
            play_alert_sound("EXIT")
            st.toast("Exit buzz triggered!", icon="🟠")
        st.markdown("</div>", unsafe_allow_html=True)
    with a4:
        status_txt = "Active (will buzz on Entry/Exit)" if enable_audio else "Muted (click button to arm)"
        st.markdown(
            f"<div style='padding-top:9px;color:#94a3b8;font-size:13px;'>{status_txt}</div>",
            unsafe_allow_html=True,
        )

    # Sub-second WebSocket LTP + Cached Candles = Near Real-Time Entry & Exit Signals
    nifty_data = engine.analyze_index("NIFTY 50")
    sensex_data = engine.analyze_index("SENSEX")
    bnf_data = engine.analyze_index("BANK NIFTY")

    check_and_trigger_alerts(
        {"NIFTY 50": nifty_data, "SENSEX": sensex_data, "BANK NIFTY": bnf_data},
        enabled=enable_audio,
    )

    cas_phase_label = (nifty_data or sensex_data or bnf_data or {}).get("cas_phase", "Regular Session")
    st.markdown(
        f"""
        <div style="background:#0f172a;border:1px solid #1e293b;border-left:4px solid #38bdf8;
                    border-radius:8px;padding:10px 16px;margin:4px 0 10px 0;
                    display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:12px;font-size:13.5px;">
            <div style="display:flex;flex-wrap:wrap;gap:22px;color:#e2e8f0;">
                {_format_top_badge("NIFTY", nifty_data)}
                {_format_top_badge("SENSEX", sensex_data)}
                {_format_top_badge("BANKNIFTY", bnf_data)}
            </div>
            <div style="color:#94a3b8;font-size:12.5px;font-weight:600;">
                CAS Status: <span style="color:#fbbf24;">{cas_phase_label}</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    reset_id = st.session_state.chart_reset_id

    # Row 1: NIFTY 50 | SENSEX
    row1_col1, row1_col2 = st.columns(2)
    with row1_col1:
        render_index_card("NIFTY 50", nifty_data, show_emas, show_forecast, show_signals, bar_spacing, reset_id)
    with row1_col2:
        render_index_card("SENSEX", sensex_data, show_emas, show_forecast, show_signals, bar_spacing, reset_id)

    # Row 2: BANK NIFTY | Live Entry/Exit Matrix + 3-Strike OTM Calls & Puts for All 3 Indices
    row2_col1, row2_col2 = st.columns(2)
    with row2_col1:
        render_index_card("BANK NIFTY", bnf_data, show_emas, show_forecast, show_signals, bar_spacing, reset_id)
    with row2_col2:
        st.markdown("### 1. Core ATM Entry / Exit Signal Matrix")
        summary_rows = []
        for idx_name, d in [("NIFTY 50", nifty_data), ("SENSEX", sensex_data), ("BANK NIFTY", bnf_data)]:
            if d:
                summary_rows.append({
                    "Index": idx_name,
                    "Entry / Exit Signal": d["action"],
                    "Option Contract": d["strike_hint"],
                    "Opt LTP / SL / Tgt": (
                        f"₹{d['opt_entry']} / ₹{d['opt_sl']} / ₹{d['opt_tgt']}"
                        if d.get("opt_entry")
                        else "-"
                    ),
                    "1-Lot Cost": d.get("opt_cost", "-"),
                    "OI Walls (Put / Call)": f"{d['put_wall']} / {d['call_wall']} (PCR {d['pcr']})",
                })
        if summary_rows:
            st.dataframe(pd.DataFrame(summary_rows), width="stretch", hide_index=True)

        st.markdown(f"### 2. OTM Calls & Puts Desk ({otm_offset} Strikes Away — All 3 Indices)")
        otm_rows = engine.get_index_otm_calls_and_puts(
            {"NIFTY 50": nifty_data, "SENSEX": sensex_data, "BANK NIFTY": bnf_data},
            otm_steps=otm_offset,
        )
        if otm_rows:
            st.dataframe(pd.DataFrame(otm_rows), width="stretch", hide_index=True)

        with st.expander("Today's Completed Entry/Exit Log & Overnight BTST Desk", expanded=False):
            all_logs = []
            for d in [nifty_data, sensex_data, bnf_data]:
                if d and d.get("trade_log"):
                    all_logs.extend(d["trade_log"])
            if all_logs:
                st.dataframe(pd.DataFrame(all_logs).sort_values(by="Exit Time", ascending=False), width="stretch", hide_index=True)
            else:
                st.caption("No completed exits yet in today's session.")

            btst_rows = []
            for idx_name, d in [("NIFTY 50", nifty_data), ("SENSEX", sensex_data), ("BANK NIFTY", bnf_data)]:
                btst_rows.append(engine.get_overnight_recommendation(idx_name, d))
            st.dataframe(pd.DataFrame(btst_rows), width="stretch", hide_index=True)

    if refresh_sec > 0:
        time.sleep(refresh_sec)
        st.rerun()