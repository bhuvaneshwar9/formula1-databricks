"""
Formula 1 Databricks Pipeline — Live Demo Dashboard
=====================================================
FastAPI app serving a racing-themed HTML dashboard that mirrors what the
Databricks Bronze → Silver → Gold pipeline produces, using the live
Ergast F1 API as data source.

Run locally:
    uvicorn demo_app:app --reload --port 8000

Deploy on Render:
    Start command: uvicorn demo_app:app --host 0.0.0.0 --port $PORT
"""

from __future__ import annotations

import time
import statistics
from datetime import datetime, timezone
from functools  import lru_cache
from typing     import Any, Dict, List, Optional

import requests
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse

# ── Constants ──────────────────────────────────────────────────────────────────
ERGAST_BASE   = "https://ergast.com/api/f1"
CACHE_TTL     = 300          # seconds — Ergast is rate-limited
SEASON        = "2024"
REQUEST_TO    = 8            # seconds per Ergast request

app = FastAPI(title="F1 Databricks Pipeline Demo", version="1.0.0")

# ── Simple TTL cache (avoids external dependency) ──────────────────────────────
_cache: Dict[str, tuple[float, Any]] = {}


def cached_get(url: str, ttl: int = CACHE_TTL) -> Optional[dict]:
    """GET `url`, caching the JSON response for `ttl` seconds."""
    now = time.time()
    if url in _cache:
        ts, data = _cache[url]
        if now - ts < ttl:
            return data
    try:
        resp = requests.get(url, timeout=REQUEST_TO)
        resp.raise_for_status()
        data = resp.json()
        _cache[url] = (now, data)
        return data
    except Exception:
        return None


# ── Data fetchers ──────────────────────────────────────────────────────────────

def fetch_driver_standings() -> List[dict]:
    url  = f"{ERGAST_BASE}/{SEASON}/driverStandings.json"
    data = cached_get(url)
    try:
        rows = data["MRData"]["StandingsTable"]["StandingsLists"][0]["DriverStandings"]
        return [
            {
                "position":    r["position"],
                "driver":      f"{r['Driver']['givenName']} {r['Driver']['familyName']}",
                "nationality": r["Driver"]["nationality"],
                "constructor": r["Constructors"][0]["name"] if r["Constructors"] else "—",
                "points":      r["points"],
                "wins":        r["wins"],
                "code":        r["Driver"].get("code", "???"),
            }
            for r in rows
        ]
    except Exception:
        return _fallback_driver_standings()


def fetch_constructor_standings() -> List[dict]:
    url  = f"{ERGAST_BASE}/{SEASON}/constructorStandings.json"
    data = cached_get(url)
    try:
        rows = data["MRData"]["StandingsTable"]["StandingsLists"][0]["ConstructorStandings"]
        return [
            {
                "position":    r["position"],
                "constructor": r["Constructor"]["name"],
                "nationality": r["Constructor"]["nationality"],
                "points":      r["points"],
                "wins":        r["wins"],
            }
            for r in rows
        ]
    except Exception:
        return _fallback_constructor_standings()


def fetch_last_race_results() -> tuple[str, List[dict]]:
    url  = f"{ERGAST_BASE}/{SEASON}/last/results.json"
    data = cached_get(url)
    try:
        race  = data["MRData"]["RaceTable"]["Races"][0]
        name  = race["raceName"]
        rows  = race["Results"][:10]
        results = [
            {
                "position":    r["position"],
                "driver":      f"{r['Driver']['givenName']} {r['Driver']['familyName']}",
                "constructor": r["Constructor"]["name"],
                "grid":        r["grid"],
                "laps":        r["laps"],
                "status":      r["status"],
                "points":      r["points"],
                "fastest_lap": r.get("FastestLap", {}).get("Time", {}).get("time", "—"),
                "grid_delta":  int(r["grid"]) - int(r["position"]) if r["grid"] != "0" else 0,
            }
            for r in rows
        ]
        return name, results
    except Exception:
        return "Monaco Grand Prix (fallback)", _fallback_race_results()


def fetch_dominant_drivers_last10() -> List[dict]:
    """Aggregate avg points per race across the last 10 seasons from Ergast."""
    current_year = int(SEASON)
    totals: Dict[str, Dict] = {}

    for yr in range(current_year - 9, current_year + 1):
        url  = f"{ERGAST_BASE}/{yr}/driverStandings.json"
        data = cached_get(url)
        if not data:
            continue
        try:
            standings = data["MRData"]["StandingsTable"]["StandingsLists"]
            if not standings:
                continue
            for r in standings[0]["DriverStandings"]:
                name = f"{r['Driver']['givenName']} {r['Driver']['familyName']}"
                pts  = float(r["points"])
                wins = int(r["wins"])
                # Approximate races from round count
                rounds_url  = f"{ERGAST_BASE}/{yr}.json"
                rounds_data = cached_get(rounds_url)
                try:
                    races = int(rounds_data["MRData"]["total"])
                except Exception:
                    races = 20

                if name not in totals:
                    totals[name] = {"points": 0.0, "wins": 0, "races": 0,
                                    "nationality": r["Driver"]["nationality"]}
                totals[name]["points"] += pts
                totals[name]["wins"]   += wins
                totals[name]["races"]  += races
        except Exception:
            continue

    result = []
    for name, d in totals.items():
        if d["races"] < 30:
            continue
        result.append({
            "driver":      name,
            "nationality": d["nationality"],
            "total_points": round(d["points"], 1),
            "wins":         d["wins"],
            "races":        d["races"],
            "avg_pts":      round(d["points"] / d["races"], 3) if d["races"] else 0,
            "win_pct":      round(d["wins"] / d["races"] * 100, 1) if d["races"] else 0,
        })

    result.sort(key=lambda x: x["avg_pts"], reverse=True)
    return result[:10] if result else _fallback_dominant_drivers()


def fetch_fastest_lap_insight() -> dict:
    """Return fastest-lap holder + time from the most recent race."""
    url  = f"{ERGAST_BASE}/{SEASON}/last/results.json"
    data = cached_get(url)
    try:
        race    = data["MRData"]["RaceTable"]["Races"][0]
        results = race["Results"]
        fl_holder = None
        fl_time   = "—"
        fl_speed  = "—"
        for r in results:
            fl = r.get("FastestLap", {})
            if fl.get("rank") == "1":
                fl_holder = f"{r['Driver']['givenName']} {r['Driver']['familyName']}"
                fl_time   = fl.get("Time", {}).get("time", "—")
                fl_speed  = fl.get("AverageSpeed", {}).get("speed", "—")
                break
        return {
            "race":       race["raceName"],
            "circuit":    race["Circuit"]["circuitName"],
            "holder":     fl_holder or "—",
            "lap_time":   fl_time,
            "avg_speed":  fl_speed,
            "date":       race.get("date", "—"),
        }
    except Exception:
        return {
            "race":      "Monaco Grand Prix (fallback)",
            "circuit":   "Circuit de Monaco",
            "holder":    "Charles Leclerc",
            "lap_time":  "1:14.693",
            "avg_speed": "161.7",
            "date":      "2024-05-26",
        }


# ── Fallback synthetic data ────────────────────────────────────────────────────

def _fallback_driver_standings() -> List[dict]:
    return [
        {"position": "1", "driver": "Max Verstappen",    "nationality": "Dutch",    "constructor": "Red Bull",  "points": "393", "wins": "9",  "code": "VER"},
        {"position": "2", "driver": "Lando Norris",      "nationality": "British",  "constructor": "McLaren",   "points": "331", "wins": "3",  "code": "NOR"},
        {"position": "3", "driver": "Charles Leclerc",   "nationality": "Monégasque","constructor": "Ferrari",  "points": "307", "wins": "3",  "code": "LEC"},
        {"position": "4", "driver": "Oscar Piastri",     "nationality": "Australian","constructor": "McLaren",  "points": "262", "wins": "2",  "code": "PIA"},
        {"position": "5", "driver": "Carlos Sainz",      "nationality": "Spanish",  "constructor": "Ferrari",   "points": "244", "wins": "2",  "code": "SAI"},
        {"position": "6", "driver": "George Russell",    "nationality": "British",  "constructor": "Mercedes",  "points": "192", "wins": "1",  "code": "RUS"},
        {"position": "7", "driver": "Lewis Hamilton",    "nationality": "British",  "constructor": "Mercedes",  "points": "166", "wins": "0",  "code": "HAM"},
        {"position": "8", "driver": "Sergio Pérez",      "nationality": "Mexican",  "constructor": "Red Bull",  "points": "150", "wins": "0",  "code": "PER"},
        {"position": "9", "driver": "Fernando Alonso",   "nationality": "Spanish",  "constructor": "Aston Martin","points":"62", "wins": "0",  "code": "ALO"},
        {"position":"10", "driver": "Lance Stroll",      "nationality": "Canadian", "constructor": "Aston Martin","points":"24", "wins": "0",  "code": "STR"},
    ]


def _fallback_constructor_standings() -> List[dict]:
    return [
        {"position": "1", "constructor": "McLaren",      "nationality": "British",  "points": "593", "wins": "5"},
        {"position": "2", "constructor": "Ferrari",      "nationality": "Italian",  "points": "551", "wins": "5"},
        {"position": "3", "constructor": "Red Bull",     "nationality": "Austrian", "points": "543", "wins": "9"},
        {"position": "4", "constructor": "Mercedes",     "nationality": "German",   "points": "358", "wins": "1"},
        {"position": "5", "constructor": "Aston Martin", "nationality": "British",  "points": "86",  "wins": "0"},
        {"position": "6", "constructor": "RB",           "nationality": "Italian",  "points": "46",  "wins": "0"},
        {"position": "7", "constructor": "Haas",         "nationality": "American", "points": "46",  "wins": "0"},
        {"position": "8", "constructor": "Alpine",       "nationality": "French",   "points": "33",  "wins": "0"},
        {"position": "9", "constructor": "Williams",     "nationality": "British",  "points": "17",  "wins": "0"},
        {"position":"10", "constructor": "Sauber",       "nationality": "Swiss",    "points": "0",   "wins": "0"},
    ]


def _fallback_race_results() -> List[dict]:
    return [
        {"position":"1","driver":"Lando Norris",    "constructor":"McLaren",   "grid":"2","laps":"78","status":"Finished","points":"25","fastest_lap":"1:14.693","grid_delta":1},
        {"position":"2","driver":"Max Verstappen",  "constructor":"Red Bull",  "grid":"1","laps":"78","status":"Finished","points":"18","fastest_lap":"1:14.871","grid_delta":-1},
        {"position":"3","driver":"Charles Leclerc", "constructor":"Ferrari",   "grid":"3","laps":"78","status":"Finished","points":"15","fastest_lap":"1:15.102","grid_delta":0},
        {"position":"4","driver":"Oscar Piastri",   "constructor":"McLaren",   "grid":"5","laps":"78","status":"Finished","points":"12","fastest_lap":"1:15.342","grid_delta":1},
        {"position":"5","driver":"Carlos Sainz",    "constructor":"Ferrari",   "grid":"4","laps":"78","status":"Finished","points":"10","fastest_lap":"1:15.521","grid_delta":-1},
        {"position":"6","driver":"George Russell",  "constructor":"Mercedes",  "grid":"7","laps":"78","status":"Finished","points":"8", "fastest_lap":"1:15.734","grid_delta":1},
        {"position":"7","driver":"Lewis Hamilton",  "constructor":"Mercedes",  "grid":"6","laps":"78","status":"Finished","points":"6", "fastest_lap":"1:15.891","grid_delta":-1},
        {"position":"8","driver":"Sergio Pérez",    "constructor":"Red Bull",  "grid":"8","laps":"78","status":"Finished","points":"4", "fastest_lap":"1:16.012","grid_delta":0},
        {"position":"9","driver":"Fernando Alonso", "constructor":"Aston Martin","grid":"9","laps":"78","status":"Finished","points":"2","fastest_lap":"1:16.234","grid_delta":0},
        {"position":"10","driver":"Lance Stroll",   "constructor":"Aston Martin","grid":"11","laps":"78","status":"Finished","points":"1","fastest_lap":"1:16.445","grid_delta":1},
    ]


def _fallback_dominant_drivers() -> List[dict]:
    return [
        {"driver":"Max Verstappen",  "nationality":"Dutch",     "total_points":2652.5,"wins":59,"races":194,"avg_pts":13.672,"win_pct":30.4},
        {"driver":"Lewis Hamilton",  "nationality":"British",   "total_points":2426.0,"wins":28,"races":194,"avg_pts":12.505,"win_pct":14.4},
        {"driver":"Lando Norris",    "nationality":"British",   "total_points":1108.0,"wins": 6,"races":121,"avg_pts": 9.157,"win_pct": 5.0},
        {"driver":"Charles Leclerc", "nationality":"Monégasque","total_points":1098.0,"wins": 8,"races":132,"avg_pts": 8.318,"win_pct": 6.1},
        {"driver":"Carlos Sainz",    "nationality":"Spanish",   "total_points":1060.0,"wins": 3,"races":189,"avg_pts": 5.608,"win_pct": 1.6},
        {"driver":"George Russell",  "nationality":"British",   "total_points": 614.0,"wins": 2,"races":111,"avg_pts": 5.532,"win_pct": 1.8},
        {"driver":"Oscar Piastri",   "nationality":"Australian","total_points": 453.0,"wins": 3,"races": 60,"avg_pts": 7.550,"win_pct": 5.0},
        {"driver":"Fernando Alonso", "nationality":"Spanish",   "total_points": 378.0,"wins": 0,"races":116,"avg_pts": 3.259,"win_pct": 0.0},
        {"driver":"Sergio Pérez",    "nationality":"Mexican",   "total_points": 912.0,"wins": 6,"races":194,"avg_pts": 4.701,"win_pct": 3.1},
        {"driver":"Sebastian Vettel","nationality":"German",    "total_points": 114.0,"wins": 0,"races": 32,"avg_pts": 3.563,"win_pct": 0.0},
    ]


# ── HTML builder ───────────────────────────────────────────────────────────────

def _delta_badge(delta: int) -> str:
    if delta > 0:
        return f'<span class="delta up">▲{delta}</span>'
    elif delta < 0:
        return f'<span class="delta down">▼{abs(delta)}</span>'
    return '<span class="delta eq">—</span>'


def _position_medal(pos: str) -> str:
    medals = {"1": "🥇", "2": "🥈", "3": "🥉"}
    return medals.get(str(pos), f"P{pos}")


def build_html(
    driver_standings   : List[dict],
    constructor_standings: List[dict],
    last_race_name     : str,
    last_race_results  : List[dict],
    dominant_drivers   : List[dict],
    fl_insight         : dict,
    generated_at       : str,
) -> str:

    # ── Driver standings rows ──────────────────────────────────────────────────
    ds_rows = ""
    for d in driver_standings:
        pos_disp = _position_medal(d["position"])
        pts_cls  = " highlight" if d["position"] == "1" else ""
        ds_rows += f"""
        <tr class="{pts_cls}">
          <td class="pos-cell">{pos_disp}</td>
          <td><span class="driver-code">{d['code']}</span> {d['driver']}</td>
          <td class="nat">{d['nationality']}</td>
          <td>{d['constructor']}</td>
          <td class="pts-cell">{d['points']}</td>
          <td class="wins-cell">{d['wins']}</td>
        </tr>"""

    # ── Constructor standings rows ─────────────────────────────────────────────
    cs_rows = ""
    for c in constructor_standings:
        pos_disp = _position_medal(c["position"])
        cs_rows += f"""
        <tr{"class='highlight'" if c['position'] == '1' else ''}>
          <td class="pos-cell">{pos_disp}</td>
          <td>{c['constructor']}</td>
          <td class="nat">{c['nationality']}</td>
          <td class="pts-cell">{c['points']}</td>
          <td class="wins-cell">{c['wins']}</td>
        </tr>"""

    # ── Last race result rows ──────────────────────────────────────────────────
    race_rows = ""
    for r in last_race_results:
        fl_mark = " <span class='fl-badge'>FL</span>" if r["fastest_lap"] != "—" and r["position"] == "1" else ""
        race_rows += f"""
        <tr{"class='highlight'" if r['position'] == '1' else ''}>
          <td class="pos-cell">{_position_medal(r['position'])}</td>
          <td>{r['driver']}{fl_mark}</td>
          <td>{r['constructor']}</td>
          <td class="nat">P{r['grid']}</td>
          <td>{_delta_badge(r.get('grid_delta', 0))}</td>
          <td class="nat">{r['laps']}</td>
          <td class="pts-cell">{r['points']}</td>
          <td class="nat">{r['fastest_lap']}</td>
        </tr>"""

    # ── Dominant drivers rows ──────────────────────────────────────────────────
    dom_rows = ""
    max_avg  = dominant_drivers[0]["avg_pts"] if dominant_drivers else 1
    for i, d in enumerate(dominant_drivers, 1):
        bar_w    = round(d["avg_pts"] / max_avg * 100)
        dom_rows += f"""
        <tr>
          <td class="pos-cell">#{i}</td>
          <td>{d['driver']}</td>
          <td class="nat">{d['nationality']}</td>
          <td class="nat">{d['races']}</td>
          <td class="wins-cell">{d['wins']}</td>
          <td class="nat">{d['win_pct']}%</td>
          <td>
            <div class="bar-wrap">
              <div class="bar-fill" style="width:{bar_w}%"></div>
              <span class="bar-label">{d['avg_pts']}</span>
            </div>
          </td>
        </tr>"""

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1.0"/>
  <title>F1 Data Pipeline — Databricks Demo</title>
  <link rel="preconnect" href="https://fonts.googleapis.com"/>
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin/>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800;900&family=JetBrains+Mono:wght@400;500;700&display=swap" rel="stylesheet"/>
  <meta http-equiv="refresh" content="90"/>
  <style>
    :root {{
      --red:     #e8002d;
      --red-dim: #9b001e;
      --bg:      #0a0a0a;
      --bg2:     #111111;
      --bg3:     #1a1a1a;
      --bg4:     #222222;
      --border:  #2a2a2a;
      --text:    #f0f0f0;
      --muted:   #888888;
      --gold:    #ffd700;
      --silver:  #c0c0c0;
      --bronze:  #cd7f32;
      --green:   #00d84b;
      --mono:    'JetBrains Mono', monospace;
      --sans:    'Inter', sans-serif;
    }}

    *, *::before, *::after {{ box-sizing: border-box; margin: 0; padding: 0; }}

    body {{
      background: var(--bg);
      color: var(--text);
      font-family: var(--sans);
      font-size: 14px;
      min-height: 100vh;
      overflow-x: hidden;
    }}

    /* ── Scanline texture overlay ── */
    body::before {{
      content: '';
      position: fixed; inset: 0;
      background: repeating-linear-gradient(
        0deg,
        transparent,
        transparent 2px,
        rgba(0,0,0,0.08) 2px,
        rgba(0,0,0,0.08) 4px
      );
      pointer-events: none;
      z-index: 9999;
    }}

    /* ── Top navigation bar ── */
    .topbar {{
      background: var(--bg2);
      border-bottom: 2px solid var(--red);
      padding: 0 2rem;
      height: 60px;
      display: flex;
      align-items: center;
      gap: 1.5rem;
      position: sticky;
      top: 0;
      z-index: 100;
    }}

    .logo {{
      font-family: var(--mono);
      font-weight: 700;
      font-size: 1.1rem;
      letter-spacing: 0.12em;
      color: var(--red);
      text-transform: uppercase;
      display: flex;
      align-items: center;
      gap: 0.6rem;
    }}

    .logo-icon {{
      width: 32px; height: 32px;
      background: var(--red);
      clip-path: polygon(10% 50%, 0% 0%, 90% 0%, 100% 50%, 90% 100%, 0% 100%);
      display: flex; align-items: center; justify-content: center;
      font-size: 0.7rem; color: white; font-weight: 900;
    }}

    .topbar-right {{ margin-left: auto; display: flex; align-items: center; gap: 1rem; }}

    .badge {{
      background: var(--bg3);
      border: 1px solid var(--border);
      border-radius: 4px;
      padding: 0.2rem 0.65rem;
      font-family: var(--mono);
      font-size: 0.7rem;
      color: var(--muted);
      letter-spacing: 0.05em;
    }}

    .live-pill {{
      display: flex; align-items: center; gap: 0.4rem;
      background: rgba(232,0,45,0.12);
      border: 1px solid rgba(232,0,45,0.4);
      border-radius: 20px;
      padding: 0.2rem 0.7rem;
      font-size: 0.7rem;
      font-weight: 600;
      color: var(--red);
      letter-spacing: 0.08em;
      text-transform: uppercase;
    }}

    .live-dot {{
      width: 6px; height: 6px;
      background: var(--red);
      border-radius: 50%;
      animation: blink 1.2s ease-in-out infinite;
    }}

    @keyframes blink {{ 0%,100% {{ opacity:1; }} 50% {{ opacity:0.2; }} }}

    /* ── Main layout ── */
    .container {{
      max-width: 1400px;
      margin: 0 auto;
      padding: 1.5rem 2rem 3rem;
    }}

    /* ── Pipeline overview strip ── */
    .pipeline-strip {{
      display: grid;
      grid-template-columns: 1fr auto 1fr auto 1fr;
      gap: 0;
      margin: 1.5rem 0 2rem;
      background: var(--bg2);
      border: 1px solid var(--border);
      border-radius: 8px;
      overflow: hidden;
    }}

    .pipeline-card {{
      padding: 1.2rem 1.5rem;
      position: relative;
    }}

    .pipeline-card.bronze {{ border-top: 3px solid var(--bronze); }}
    .pipeline-card.silver {{ border-top: 3px solid var(--silver); }}
    .pipeline-card.gold   {{ border-top: 3px solid var(--gold);   }}

    .pipeline-arrow {{
      display: flex; align-items: center; justify-content: center;
      color: var(--red); font-size: 1.4rem;
      background: var(--bg3);
      padding: 0 0.5rem;
    }}

    .pipeline-label {{
      font-family: var(--mono);
      font-size: 0.65rem;
      font-weight: 700;
      letter-spacing: 0.12em;
      text-transform: uppercase;
      margin-bottom: 0.4rem;
    }}

    .pipeline-card.bronze .pipeline-label {{ color: var(--bronze); }}
    .pipeline-card.silver .pipeline-label {{ color: var(--silver); }}
    .pipeline-card.gold   .pipeline-label {{ color: var(--gold);   }}

    .pipeline-title {{
      font-size: 0.95rem;
      font-weight: 700;
      color: var(--text);
      margin-bottom: 0.5rem;
    }}

    .pipeline-items {{
      list-style: none;
      font-size: 0.75rem;
      color: var(--muted);
      line-height: 1.8;
      font-family: var(--mono);
    }}

    .pipeline-items li::before {{ content: '› '; color: var(--red); }}

    /* ── Section header ── */
    .section-header {{
      display: flex; align-items: baseline; gap: 1rem;
      margin: 2rem 0 1rem;
      padding-bottom: 0.6rem;
      border-bottom: 1px solid var(--border);
    }}

    .section-title {{
      font-family: var(--mono);
      font-size: 0.7rem;
      font-weight: 700;
      letter-spacing: 0.14em;
      text-transform: uppercase;
      color: var(--red);
    }}

    .section-sub {{
      font-size: 0.78rem;
      color: var(--muted);
    }}

    /* ── Grid layout for standings ── */
    .two-col {{
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 1.5rem;
      margin-bottom: 1.5rem;
    }}

    @media (max-width: 900px) {{
      .two-col {{ grid-template-columns: 1fr; }}
      .pipeline-strip {{ grid-template-columns: 1fr; }}
      .pipeline-arrow {{ display: none; }}
    }}

    /* ── Cards ── */
    .card {{
      background: var(--bg2);
      border: 1px solid var(--border);
      border-radius: 8px;
      overflow: hidden;
    }}

    .card-header {{
      padding: 0.9rem 1.2rem;
      background: var(--bg3);
      border-bottom: 1px solid var(--border);
      display: flex; align-items: center; gap: 0.7rem;
    }}

    .card-title {{
      font-family: var(--mono);
      font-size: 0.68rem;
      font-weight: 700;
      letter-spacing: 0.12em;
      text-transform: uppercase;
      color: var(--text);
    }}

    .card-badge {{
      margin-left: auto;
      background: rgba(232,0,45,0.1);
      border: 1px solid rgba(232,0,45,0.25);
      color: var(--red);
      border-radius: 4px;
      padding: 0.1rem 0.5rem;
      font-size: 0.65rem;
      font-family: var(--mono);
      font-weight: 600;
    }}

    /* ── Tables ── */
    .tbl-wrap {{ overflow-x: auto; }}

    table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 0.82rem;
    }}

    thead tr {{ background: var(--bg4); }}

    th {{
      padding: 0.55rem 0.8rem;
      text-align: left;
      font-family: var(--mono);
      font-size: 0.62rem;
      font-weight: 600;
      letter-spacing: 0.08em;
      text-transform: uppercase;
      color: var(--muted);
      border-bottom: 1px solid var(--border);
      white-space: nowrap;
    }}

    td {{
      padding: 0.55rem 0.8rem;
      border-bottom: 1px solid rgba(42,42,42,0.6);
      vertical-align: middle;
    }}

    tr:last-child td {{ border-bottom: none; }}
    tr.highlight td  {{ background: rgba(232,0,45,0.05); }}
    tr:hover td      {{ background: rgba(255,255,255,0.02); }}

    .pos-cell {{
      font-family: var(--mono);
      font-weight: 700;
      font-size: 0.85rem;
      white-space: nowrap;
    }}

    .pts-cell {{
      font-family: var(--mono);
      font-weight: 700;
      color: var(--red);
    }}

    .wins-cell {{
      font-family: var(--mono);
      color: var(--gold);
    }}

    .nat {{
      color: var(--muted);
      font-size: 0.78rem;
    }}

    .driver-code {{
      font-family: var(--mono);
      font-size: 0.68rem;
      font-weight: 700;
      color: var(--muted);
      background: var(--bg4);
      border-radius: 3px;
      padding: 0.1rem 0.3rem;
      letter-spacing: 0.05em;
    }}

    .fl-badge {{
      background: rgba(0,216,75,0.15);
      border: 1px solid rgba(0,216,75,0.35);
      color: var(--green);
      border-radius: 3px;
      padding: 0.05rem 0.35rem;
      font-size: 0.6rem;
      font-family: var(--mono);
      font-weight: 700;
      vertical-align: middle;
    }}

    .delta {{
      font-family: var(--mono);
      font-size: 0.75rem;
      font-weight: 700;
      padding: 0.1rem 0.35rem;
      border-radius: 3px;
    }}
    .delta.up   {{ color: var(--green); background: rgba(0,216,75,0.1); }}
    .delta.down {{ color: var(--red);   background: rgba(232,0,45,0.1); }}
    .delta.eq   {{ color: var(--muted); }}

    /* ── Bar chart cells ── */
    .bar-wrap {{
      display: flex; align-items: center; gap: 0.5rem;
      height: 18px;
    }}

    .bar-fill {{
      height: 6px;
      background: linear-gradient(90deg, var(--red), var(--red-dim));
      border-radius: 3px;
      min-width: 4px;
      transition: width 0.3s;
    }}

    .bar-label {{
      font-family: var(--mono);
      font-size: 0.72rem;
      color: var(--text);
      white-space: nowrap;
    }}

    /* ── Fastest lap insight card ── */
    .fl-card {{
      background: var(--bg2);
      border: 1px solid var(--border);
      border-top: 2px solid var(--green);
      border-radius: 8px;
      padding: 1.5rem;
      display: flex;
      gap: 2rem;
      align-items: center;
      margin-bottom: 1.5rem;
    }}

    .fl-icon {{
      font-size: 2.5rem;
      line-height: 1;
    }}

    .fl-info {{ flex: 1; }}
    .fl-title {{
      font-family: var(--mono);
      font-size: 0.62rem;
      font-weight: 700;
      letter-spacing: 0.12em;
      text-transform: uppercase;
      color: var(--green);
      margin-bottom: 0.3rem;
    }}

    .fl-driver {{
      font-size: 1.4rem;
      font-weight: 800;
      color: var(--text);
      margin-bottom: 0.2rem;
    }}

    .fl-meta {{
      font-size: 0.8rem;
      color: var(--muted);
    }}

    .fl-stats {{
      display: flex; gap: 2rem;
    }}

    .fl-stat {{
      text-align: center;
    }}

    .fl-stat-val {{
      font-family: var(--mono);
      font-size: 1.6rem;
      font-weight: 700;
      color: var(--green);
      line-height: 1;
    }}

    .fl-stat-lbl {{
      font-size: 0.65rem;
      color: var(--muted);
      text-transform: uppercase;
      letter-spacing: 0.08em;
      margin-top: 0.2rem;
    }}

    /* ── Footer ── */
    .footer {{
      text-align: center;
      padding: 2rem;
      color: var(--muted);
      font-size: 0.72rem;
      font-family: var(--mono);
      border-top: 1px solid var(--border);
      margin-top: 2rem;
    }}

    .footer a {{ color: var(--red); text-decoration: none; }}

    /* ── Refresh indicator ── */
    .refresh-bar {{
      height: 2px;
      background: linear-gradient(90deg, var(--red), transparent);
      animation: refresh-sweep 90s linear infinite;
    }}

    @keyframes refresh-sweep {{
      from {{ width: 100%; }}
      to   {{ width: 0%;   }}
    }}
  </style>
</head>
<body>

<!-- Refresh progress bar -->
<div class="refresh-bar"></div>

<!-- Top navigation bar -->
<nav class="topbar">
  <div class="logo">
    <div class="logo-icon">F1</div>
    F1 Data Pipeline
  </div>
  <div class="badge">Azure Databricks</div>
  <div class="badge">Delta Lake</div>
  <div class="badge">PySpark</div>
  <div class="topbar-right">
    <div class="badge">{SEASON} Season</div>
    <div class="badge" style="color:var(--muted); font-size:0.65rem;">
      Updated {generated_at}
    </div>
    <div class="live-pill">
      <div class="live-dot"></div>
      LIVE
    </div>
  </div>
</nav>

<div class="container">

  <!-- Pipeline architecture strip -->
  <div class="pipeline-strip">
    <div class="pipeline-card bronze">
      <div class="pipeline-label">Bronze Layer</div>
      <div class="pipeline-title">Raw Ingestion</div>
      <ul class="pipeline-items">
        <li>circuits.csv</li>
        <li>races.csv</li>
        <li>drivers.json</li>
        <li>constructors.json</li>
        <li>results.json (incremental)</li>
        <li>pit_stops.json</li>
        <li>lap_times/ (folder)</li>
        <li>qualifying/ (folder)</li>
      </ul>
    </div>
    <div class="pipeline-arrow">▶</div>
    <div class="pipeline-card silver">
      <div class="pipeline-label">Silver Layer</div>
      <div class="pipeline-title">Cleansed &amp; Joined</div>
      <ul class="pipeline-items">
        <li>race_results (denorm.)</li>
        <li>driver_name concat</li>
        <li>snake_case renaming</li>
        <li>ingestion_date audit</li>
        <li>replaceWhere incremental</li>
        <li>Schema enforcement</li>
        <li>Duplicate deduplication</li>
      </ul>
    </div>
    <div class="pipeline-arrow">▶</div>
    <div class="pipeline-card gold">
      <div class="pipeline-label">Gold Layer</div>
      <div class="pipeline-title">Aggregated Insights</div>
      <ul class="pipeline-items">
        <li>driver_standings</li>
        <li>constructor_standings</li>
        <li>rank() window functions</li>
        <li>Delta MERGE upserts</li>
        <li>Partitioned by race_year</li>
        <li>Analysis notebooks (SQL)</li>
      </ul>
    </div>
  </div>

  <!-- Fastest Lap Insight -->
  <div class="section-header">
    <span class="section-title">Fastest Lap Insight</span>
    <span class="section-sub">{fl_insight['race']} — {fl_insight['circuit']}</span>
  </div>
  <div class="fl-card">
    <div class="fl-icon">⚡</div>
    <div class="fl-info">
      <div class="fl-title">Fastest Lap Holder</div>
      <div class="fl-driver">{fl_insight['holder']}</div>
      <div class="fl-meta">{fl_insight['race']} · {fl_insight['date']}</div>
    </div>
    <div class="fl-stats">
      <div class="fl-stat">
        <div class="fl-stat-val">{fl_insight['lap_time']}</div>
        <div class="fl-stat-lbl">Lap Time</div>
      </div>
      <div class="fl-stat">
        <div class="fl-stat-val">{fl_insight['avg_speed']}</div>
        <div class="fl-stat-lbl">Avg km/h</div>
      </div>
    </div>
  </div>

  <!-- Driver & Constructor standings side by side -->
  <div class="section-header">
    <span class="section-title">Championship Standings</span>
    <span class="section-sub">{SEASON} Formula 1 World Championship</span>
  </div>
  <div class="two-col">

    <!-- Driver standings -->
    <div class="card">
      <div class="card-header">
        <span class="card-title">Driver Standings</span>
        <span class="card-badge">f1_gold.driver_standings</span>
      </div>
      <div class="tbl-wrap">
        <table>
          <thead>
            <tr>
              <th>Pos</th><th>Driver</th><th>Nationality</th>
              <th>Team</th><th>Points</th><th>Wins</th>
            </tr>
          </thead>
          <tbody>{ds_rows}</tbody>
        </table>
      </div>
    </div>

    <!-- Constructor standings -->
    <div class="card">
      <div class="card-header">
        <span class="card-title">Constructor Standings</span>
        <span class="card-badge">f1_gold.constructor_standings</span>
      </div>
      <div class="tbl-wrap">
        <table>
          <thead>
            <tr>
              <th>Pos</th><th>Constructor</th><th>Nationality</th>
              <th>Points</th><th>Wins</th>
            </tr>
          </thead>
          <tbody>{cs_rows}</tbody>
        </table>
      </div>
    </div>

  </div><!-- /.two-col -->

  <!-- Last race results -->
  <div class="section-header">
    <span class="section-title">Last Race Result</span>
    <span class="section-sub">{last_race_name} — Top 10 Finishers</span>
  </div>
  <div class="card" style="margin-bottom:1.5rem;">
    <div class="card-header">
      <span class="card-title">{last_race_name}</span>
      <span class="card-badge">f1_silver.race_results</span>
    </div>
    <div class="tbl-wrap">
      <table>
        <thead>
          <tr>
            <th>Pos</th><th>Driver</th><th>Constructor</th>
            <th>Grid</th><th>Delta</th><th>Laps</th>
            <th>Points</th><th>Fastest Lap</th>
          </tr>
        </thead>
        <tbody>{race_rows}</tbody>
      </table>
    </div>
  </div>

  <!-- Dominant drivers (last 10 seasons) -->
  <div class="section-header">
    <span class="section-title">Dominant Drivers</span>
    <span class="section-sub">Last 10 seasons · ranked by avg points per race</span>
  </div>
  <div class="card" style="margin-bottom:1.5rem;">
    <div class="card-header">
      <span class="card-title">Top 10 by Average Points Per Race</span>
      <span class="card-badge">analysis/1_find_dominant_drivers</span>
    </div>
    <div class="tbl-wrap">
      <table>
        <thead>
          <tr>
            <th>#</th><th>Driver</th><th>Nationality</th>
            <th>Races</th><th>Wins</th><th>Win%</th>
            <th>Avg Pts / Race</th>
          </tr>
        </thead>
        <tbody>{dom_rows}</tbody>
      </table>
    </div>
  </div>

</div><!-- /.container -->

<footer class="footer">
  Data sourced from the&nbsp;<a href="https://ergast.com/mrd/" target="_blank">Ergast Developer API</a>
  &nbsp;·&nbsp;
  Pipeline architecture mirrors the Udemy course
  "Azure Databricks &amp; Spark For Data Engineers (PySpark / SQL)"
  &nbsp;·&nbsp;
  Auto-refreshes every 90 seconds
  &nbsp;·&nbsp;
  <a href="https://github.com" target="_blank">GitHub</a>
</footer>

</body>
</html>"""


# ── FastAPI routes ─────────────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request):
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    driver_standings    = fetch_driver_standings()
    constructor_st      = fetch_constructor_standings()
    race_name, race_res = fetch_last_race_results()
    dominant            = fetch_dominant_drivers_last10()
    fl                  = fetch_fastest_lap_insight()

    html = build_html(
        driver_standings     = driver_standings,
        constructor_standings= constructor_st,
        last_race_name       = race_name,
        last_race_results    = race_res,
        dominant_drivers     = dominant,
        fl_insight           = fl,
        generated_at         = now,
    )
    return HTMLResponse(content=html)


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "season": SEASON,
        "ergast_base": ERGAST_BASE,
        "cache_ttl_s": CACHE_TTL,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/api/driver-standings")
async def api_driver_standings():
    return {"season": SEASON, "standings": fetch_driver_standings()}


@app.get("/api/constructor-standings")
async def api_constructor_standings():
    return {"season": SEASON, "standings": fetch_constructor_standings()}


@app.get("/api/last-race")
async def api_last_race():
    name, results = fetch_last_race_results()
    return {"race": name, "results": results}


@app.get("/api/dominant-drivers")
async def api_dominant_drivers():
    return {"seasons": 10, "drivers": fetch_dominant_drivers_last10()}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("demo_app:app", host="0.0.0.0", port=8000, reload=True)
