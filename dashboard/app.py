import base64
import html
import os
from pathlib import Path

import altair as alt
import numpy as np
import pandas as pd
import requests
import streamlit as st

API_URL = os.getenv("API_URL", "http://backend:5000").rstrip("/")

st.set_page_config(page_title="Smog-EWS", page_icon="🌫️", layout="wide")

# (upper limit, name, background, text, advice)
AQI = [
    (50, "Good", "#22a05a", "#fff", "Air quality is satisfactory."),
    (100, "Moderate", "#f5c518", "#2b2300", "Unusually sensitive people may notice effects."),
    (150, "Unhealthy for sensitive groups", "#f5821f", "#241000", "Sensitive groups may be affected."),
    (200, "Unhealthy", "#d93636", "#fff", "Everyone may begin to feel health effects."),
    (300, "Very unhealthy", "#8e44ad", "#fff", "Health risk is increased for everyone."),
    (float("inf"), "Hazardous", "#6b1028", "#fff", "Everyone may experience serious effects."),
]
# Project PM2.5 alert levels (not official AQI categories)
SEV = {"ELEVATED": ("Elevated", "#f5c518", "#2b2300"),
       "HIGH": ("High", "#f5821f", "#241000"),
       "VERY_HIGH": ("Very high", "#d93636", "#fff")}
NONE = (0, "Unavailable", "#64748b", "#fff", "No AQI value is available.")
OBS, PRED = "#3b82f6", "#ec4899"


def band(v):
    return NONE if pd.isna(v) else next(b for b in AQI if v <= b[0])


def esc(v):
    return html.escape(str(v))


def n(v, d=1):
    v = pd.to_numeric(v, errors="coerce")
    return "—" if pd.isna(v) else f"{v:.{d}f}"


def when(v):
    t = pd.to_datetime(v, errors="coerce")
    return "Time not available" if pd.isna(t) else t.strftime("%d %b, %I:%M %p")


def md(s):
    st.markdown(s, unsafe_allow_html=True)


@st.cache_data(ttl=60, show_spinner=False)
def fetch(path, params=None):
    r = requests.get(f"{API_URL}{path}", params=params, timeout=12)
    r.raise_for_status()
    return r.json()


def records(payload, *keys):
    if isinstance(payload, dict):
        payload = next((payload[k] for k in keys if isinstance(payload.get(k), list)), [])
    return [x for x in payload if isinstance(x, dict)] if isinstance(payload, list) else []


# ---------- theme (dark by default, remembered in the URL) ----------
if "light" not in st.session_state:
    st.session_state.light = st.query_params.get("theme") == "light"
light = st.session_state.light
page_bg, card, ink, muted, line = (
    ("#eef2f8", "#ffffff", "#172033", "#5d6980", "#dde3ee") if light
    else ("#0e1424", "#182035", "#eef2ff", "#9aa6c0", "#2a3450"))

def skyline(color, opacity=1):
    heights = [60, 95, 70, 130, 80, 50, 110, 75, 150, 90, 65, 120, 55, 100, 70]
    towers = "".join(f'<rect x="{i*96+8}" y="{200-h}" width="{58+i%3*14}" height="{h}" rx="4"/>' for i, h in enumerate(heights))
    svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1440 220" fill="{color}" opacity="{opacity}">'
           f'<path opacity=".5" d="M0 140Q240 40 480 130T960 110T1440 90V220H0Z"/>{towers}<rect y="195" width="1440" height="25"/></svg>')
    return "data:image/svg+xml;base64," + base64.b64encode(svg.encode()).decode()


# Put a background.jpg next to app.py to use your own photo instead of the drawn skyline
photo = Path(__file__).with_name("background.jpg")
if photo.exists():
    shade = "rgba(238,242,248,.82)" if light else "rgba(14,20,36,.82)"
    wall = (f"linear-gradient({shade},{shade}),url(data:image/jpeg;base64,{base64.b64encode(photo.read_bytes()).decode()}) "
            f"center/cover fixed")
else:
    top_sky, towers = ("#c9dcfb", "#b7c6e0") if light else ("#1d3159", "#27365a")
    wall = f"url({skyline(towers)}) bottom/100% auto no-repeat fixed,linear-gradient({top_sky},{page_bg} 70%) fixed"

md(f"""<style>
@import url('https://fonts.googleapis.com/css2?family=Outfit:wght@300;400;500;700&display=swap');
.stApp{{background:{wall};color:{ink}}} .stApp,.stApp p,.stApp h3,.stApp button{{font-family:Outfit,sans-serif}}
.stApp h3,.stApp label p{{color:{ink}}} header[data-testid="stHeader"]{{background:transparent}}
.block-container{{max-width:1320px;padding-top:3.5rem;padding-bottom:9rem}}
[data-testid="stMarkdownContainer"]{{margin-bottom:0}}
div[role=radiogroup] label{{justify-content:center;gap:0}} div[role=radiogroup] label div{{margin-left:0;padding-left:0}}
div[role=radiogroup]{{gap:8px;flex-wrap:wrap}}
div[role=radiogroup] label{{background:{card};border:1px solid {line};border-radius:99px;padding:7px 18px;margin:0;transition:.15s}}
div[role=radiogroup] label:hover{{border-color:{OBS};transform:translateY(-1px)}}
div[role=radiogroup] label>div:first-child{{display:none}}
div[role=radiogroup] label>div>div:first-child:not([data-testid="stMarkdownContainer"]){{display:none}}
div[role=radiogroup] label:has(input:checked){{background:{ink};border-color:{ink}}}
div[role=radiogroup] label:has(input:checked) p{{color:{page_bg}}}
div[role=radiogroup] label:has(input:focus-visible){{outline:2px solid {OBS}}}
.stButton button{{background:{card};color:{ink};border:1px solid {line};border-radius:99px}}
.box{{background:{card};border-radius:24px;padding:20px 22px}}
.side{{height:400px;box-sizing:border-box;overflow:auto}}
.soft{{color:{muted};font-size:13px}}
.pill{{display:inline-block;padding:4px 12px;border-radius:99px;font-size:12px;font-weight:500}}
.strip{{border-radius:14px;padding:9px 16px;font-size:14px}}
.hero{{border-radius:32px;padding:28px 34px;height:400px;box-sizing:border-box;position:relative;overflow:hidden}}
.hero:after{{content:"";position:absolute;width:260px;height:260px;border-radius:50%;right:-60px;top:-70px;background:rgba(255,255,255,.22);box-shadow:0 0 90px 40px rgba(255,255,255,.18)}}
.big{{font-size:clamp(80px,11vw,140px);font-weight:300;line-height:1}}
.scale{{display:flex;height:10px;border-radius:9px;position:relative;margin-top:18px;box-shadow:0 0 0 3px #fff}}
.scale i{{flex:1}} .scale b{{position:absolute;top:-5px;width:20px;height:20px;border-radius:50%;background:#fff;border:4px solid #172033;transform:translateX(-50%)}}
.stats{{display:grid;grid-template-columns:repeat(auto-fit,minmax(125px,1fr));gap:12px;}}
.stats div{{background:{card};border-radius:20px;padding:14px 18px;color:{muted};font-size:13px}}
.stats strong{{display:block;color:{ink};font-size:27px;font-weight:500}}
.st-key-bento{{display:grid;grid-template-columns:1.6fr 1.1fr 1fr;grid-template-rows:repeat(6,72px);gap:16px}}
.st-key-bento>div,.st-key-bento [class*="st-key-go"] div{{width:100%!important;height:100%}}
.st-key-bento [class*="st-key-go"] div[data-testid="stMarkdownContainer"]{{height:auto}}
.st-key-bento button{{width:100%;height:100%;border:0;border-radius:24px;padding:16px 22px;justify-content:flex-start;align-items:flex-start;text-align:left;overflow:hidden}}
.st-key-bento button div,.st-key-bento button>span{{display:flex;flex-direction:column;justify-content:flex-start;align-items:flex-start;width:100%!important;text-align:left}}
.st-key-bento button p{{margin:0;line-height:1.35;font-size:13px;text-align:left}}
.st-key-bento button strong{{display:block;font-size:32px;font-weight:500;line-height:1.15}}
.st-key-bento .st-key-go0 button strong{{font-size:120px;font-weight:300;margin:30px 0}}
@media(max-width:700px){{.st-key-bento{{display:flex;flex-direction:column}} .st-key-bento button{{min-height:130px}} .hero,.side{{height:auto}}}}
</style>""")


def pill(label, bg, fg):
    return f'<span class="pill" style="background:{bg};color:{fg}">{esc(label)}</span>'


def style(chart, height=300):
    return (chart.properties(height=height, background="transparent")
            .configure_view(strokeWidth=0)
            .configure_axis(labelColor=muted, titleColor=muted, gridColor=line, labelFontSize=12)
            .configure_legend(labelColor=ink, titleColor=muted, orient="top"))


def show(chart, height=300):
    st.altair_chart(style(chart, height), use_container_width=True, theme=None)


def alert_card(a, cls=""):
    name, bg, fg = SEV.get(str(a.get("severity", "")).upper(), ("Alert", "#64748b", "#fff"))
    city = a.get("city", "Unknown city")
    text = a.get("message") or a.get("description") or f"PM2.5 is forecast at {n(a.get('predicted_pm25'))} µg/m³."
    advice = a.get("precautions") or a.get("recommendation") or a.get("advice")
    if isinstance(advice, list):
        advice = "; ".join(map(str, advice))
    md(f'<div class="box {cls}" style="border-left:8px solid {bg}">{pill(name, bg, fg)}'
       f'<h3>{esc(a.get("title") or f"{name} PM2.5 forecast for {city}")}</h3><p>{esc(text)}</p>'
       + (f'<p><b>Precautions:</b> {esc(advice)}</p>' if advice else "")
       + f'<div class="soft">{esc(city)}<br>Forecast for {when(a.get("forecast_for") or a.get("forecast_time"))}'
       + (f'<br>Detected {when(a.get("detected_at"))}' if a.get("detected_at") else "")
       + (f'<br>Model: {esc(a["model_name"])}' if a.get("model_name") else "") + '</div></div>')


def go_alerts():
    st.session_state.page = "Alerts"


def pick(city):
    st.session_state.city = city


# ---------- data ----------
try:
    df = pd.DataFrame(records(fetch("/api/predictions"), "predictions", "data"))
except (requests.RequestException, ValueError) as exc:
    st.error(f"Could not load forecasts from {API_URL}. Check that the backend is running. ({exc})")
    st.stop()
if not {"city", "current_pm25", "predicted_pm25"} <= set(df.columns):
    st.warning("No usable forecast records yet. Check the prediction pipeline.")
    st.stop()
for col in ["current_pm25", "predicted_pm25", "us_aqi"]:
    df[col] = pd.to_numeric(df.get(col), errors="coerce")
df = df.dropna(subset=["city", "current_pm25", "predicted_pm25"]).drop_duplicates("city")
if df.empty:
    st.warning("The API returned no usable PM2.5 readings.")
    st.stop()
df = df.sort_values(["us_aqi", "current_pm25"], ascending=False)  # most polluted first
cities = sorted(df.city.astype(str))

alerts_ok = True
try:
    active = records(fetch("/api/alerts"), "alerts", "active_alerts", "new_alerts")
except (requests.RequestException, ValueError):
    active, alerts_ok = [], False
active = [a for a in active if not a.get("stale") and str(a.get("severity", "")).upper() in SEV]
active.sort(key=lambda a: str(a.get("detected_at") or a.get("forecast_for") or a.get("forecast_time") or ""), reverse=True)


def history():
    try:
        h = pd.DataFrame(records(fetch("/api/alerts/history", {"limit": 100}), "alerts", "history", "records"))
    except (requests.RequestException, ValueError):
        st.warning("Alert history is temporarily unavailable.")
        return pd.DataFrame()
    return h


if st.session_state.get("city") not in cities:
    st.session_state.city = "Lahore" if "Lahore" in cities else cities[0]
st.session_state.city = st.session_state.city  # keep selection on pages without the picker

# ---------- alert strip and navigation ----------
left, right = st.columns([6, 1], vertical_alignment="center")
with left:
    if active:
        a = active[0]
        name, bg, fg = SEV[str(a["severity"]).upper()]
        md(f'<div class="strip" style="background:{bg};color:{fg}">⚠ <b>{name} alert, {esc(a.get("city", ""))}:</b> '
           f'PM2.5 forecast {n(a.get("predicted_pm25"))} µg/m³</div>')
    else:
        msg = "No active pollution alerts." if alerts_ok else "Alert status is unavailable right now."
        md(f'<div class="strip" style="background:{card}">{msg}</div>')
right.button("View details", on_click=go_alerts, use_container_width=True)

nav, mode, ref = st.columns([5, 1, 1], vertical_alignment="center")
page = nav.radio("Page", ["Home", "Analytics", "Alerts"], key="page", horizontal=True, label_visibility="collapsed")
mode.toggle("Light mode", key="light")
st.query_params["theme"] = "light" if st.session_state.light else "dark"
if ref.button("Refresh", use_container_width=True):
    fetch.clear()
    st.rerun()

if page != "Alerts":
    st.radio("City", cities, key="city", horizontal=True, label_visibility="collapsed")
city = st.session_state.city
row = df[df.city == city].iloc[0]
_, cat, bg, fg, advice = band(row.us_aqi)
delta = row.predicted_pm25 - row.current_pm25

# ---------- home ----------
if page == "Home":
    hero, side = st.columns([1.7, 1])
    with hero:
        pos = np.interp(row.us_aqi, [0, 50, 100, 150, 200, 300, 500], np.linspace(0, 100, 7))
        scale = "".join(f'<i style="background:{b[2]}"></i>' for b in AQI)
        marker = "" if pd.isna(row.us_aqi) else f'<b style="left:{pos}%"></b>'
        md(f'<div class="hero" style="background:url({skyline('#000', .16)}) bottom/100% auto no-repeat,{bg};color:{fg}"><div style="font-size:22px">{esc(city)}</div>'
           f'<div class="big">{n(row.us_aqi, 0)}</div><div style="font-size:24px;font-weight:500">{cat}</div>'
           f'<div>US AQI. {advice}</div><div class="scale">{scale}{marker}</div>'
           f'<div style="margin-top:14px;font-size:13px">Observed {when(row.get("observation_time"))}</div></div>')
    with side:
        if active:
            alert_card(active[0], "side")
        else:
            md(f'<div class="box side"><h3>Latest alert</h3><p class="soft">{"Nothing active. Past events are under Alerts." if alerts_ok else "The alert service did not respond."}</p></div>')

    stats = [("PM2.5 now", n(row.current_pm25), "µg/m³"),
             (f'PM2.5 in {n(row.get("forecast_horizon_hours", 6), 0)} h (model)', n(row.predicted_pm25), "µg/m³"),
             ("Expected change", f"{delta:+.1f}", "µg/m³")]
    for key, label, unit in [("pm10", "PM10", "µg/m³"), ("nitrogen_dioxide", "NO₂", "µg/m³"),
                             ("ozone", "Ozone", "µg/m³"), ("sulphur_dioxide", "SO₂", "µg/m³"),
                             ("carbon_monoxide", "CO", "µg/m³"), ("temperature_2m", "Temperature", "°C"),
                             ("relative_humidity_2m", "Humidity", "%"), ("wind_speed_10m", "Wind", "km/h")]:
        if pd.notna(row.get(key)):
            stats.append((label, n(row.get(key)), unit))
    md('<div class="stats">' + "".join(f'<div>{l}<strong>{v}</strong>{u}</div>' for l, v, u in stats) + "</div>")

    st.markdown("### Most polluted cities")
    top = df.head(6).to_dict("records")

    css = ""
    with st.container(key="bento"):
        for i, r in enumerate(top):
            _, c, b, f, _ = band(r["us_aqi"])
            col = 1 if i == 0 else 2 if i < 3 else 3
            group = [j for j in range(len(top)) if (1 if j == 0 else 2 if j < 3 else 3) == col]
            span = 6 // len(group)
            css += (f".st-key-bento .st-key-go{i}{{grid-column:{col};grid-row:{group.index(i)*span+1}/span {span}}}"
                    f".st-key-bento .st-key-go{i} button,.st-key-bento .st-key-go{i} button p{{background:{b};color:{f}}}"
                    f".st-key-bento .st-key-go{i} button p{{background:none}}")
            st.button(f'{r["city"]}\n\n**{n(r["us_aqi"], 0)}**\n\n{c}\n\nPM2.5 {n(r["current_pm25"])} µg/m³\n\n'
                      f'{when(r.get("observation_time"))}', key=f"go{i}", on_click=pick, args=(r["city"],))
    md(f"<style>{css}</style>")

# ---------- analytics ----------
elif page == "Analytics":
    long = df.melt("city", ["current_pm25", "predicted_pm25"], "kind", "pm25")
    long["kind"] = long.kind.map({"current_pm25": "Observed", "predicted_pm25": "Predicted"})
    color = alt.Color("kind:N", title=None, scale=alt.Scale(domain=["Observed", "Predicted"], range=[OBS, PRED]))
    base = alt.Chart(long).encode(y=alt.Y("city:N", title=None), x=alt.X("pm25:Q", title="PM2.5 (µg/m³)"))
    st.markdown("### Observed vs predicted")
    show(base.mark_line(color=muted, strokeWidth=3).encode(detail="city:N")
         + base.mark_point(filled=True, size=220, opacity=1).encode(
             color=color, shape=alt.Shape("kind:N", title=None),
             tooltip=["city", "kind", alt.Tooltip("pm25:Q", format=".1f")]))

    one, two = st.columns(2)
    with one:
        st.markdown("### AQI by city")
        d = df[["city", "us_aqi"]].dropna().copy()
        d["category"] = [band(v)[1] for v in d.us_aqi]
        show(alt.Chart(d).mark_bar(cornerRadiusEnd=8).encode(
            y=alt.Y("city:N", sort="-x", title=None), x=alt.X("us_aqi:Q", title="US AQI"),
            color=alt.Color("category:N", title=None, scale=alt.Scale(
                domain=[x[1] for x in AQI], range=[x[2] for x in AQI])),
            tooltip=["city", "us_aqi", "category"]))
    with two:
        st.markdown(f"### Alerted forecasts, {city}")
        h = history()
        if {"city", "predicted_pm25", "forecast_for"} <= set(h.columns):
            h = h[h.city == city].copy()
            h["time"] = pd.to_datetime(h.forecast_for, errors="coerce", utc=True)
            h["pm25"] = pd.to_numeric(h.predicted_pm25, errors="coerce")
            h = h.dropna(subset=["time", "pm25"])
        else:
            h = pd.DataFrame()
        if h.empty:
            st.info("No saved alert forecasts for this city yet.")
        else:
            show(alt.Chart(h).mark_line(point=True, color=PRED).encode(
                x=alt.X("time:T", title="Forecast time (UTC)"), y=alt.Y("pm25:Q", title="µg/m³"),
                tooltip=["time:T", "pm25:Q"]))
            st.caption("Only forecasts that raised an alert, so this is not a full pollution trend.")

# ---------- alerts ----------
else:
    st.markdown("### Alert history")
    h = history()
    if h.empty:
        st.info("No alert events to show.")
    else:
        f1, f2 = st.columns([3, 1])
        level = f1.radio("Severity", ["All", *SEV], horizontal=True, format_func=lambda x: SEV[x][0] if x in SEV else x)
        newest = f2.toggle("Newest first", value=True)
        if level != "All" and "severity" in h:
            h = h[h.severity.astype(str).str.upper() == level]
        if "detected_at" in h:
            h = h.sort_values("detected_at", ascending=not newest)
        if h.empty:
            st.info("No alerts at this level.")
        cols = st.columns(2)
        for i, item in enumerate(h.to_dict("records")):
            with cols[i % 2]:
                alert_card({k: v for k, v in item.items() if not (pd.api.types.is_scalar(v) and pd.isna(v))})

md('<p class="soft">Smog-EWS, University of Central Punjab. Forecasts and alerts are experimental, '
   'not official measurements or public-health warnings.</p>')