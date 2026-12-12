"""
ERA5 daily ingest: Open-Meteo -> climate.daily_climate.   Run from the repo root:
    python -m src.pipeline --mode backfill
    python -m src.pipeline --mode incremental
"""
import argparse
import csv
import logging
import os
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Optional, Tuple

from dotenv import load_dotenv
from psycopg2.extras import Json, execute_values
from sqlalchemy import create_engine, text

from src.open_meteo_client import ApiError, OpenMeteoClient

log = logging.getLogger("pipeline")

ERA5_START = date(1940, 1, 1)   # matches the CHECK on daily_climate.obs_date
ERA5_LAG_DAYS = 6               # ERA5 lags ~5 days; one extra day of margin
REFRESH_DAYS = 30               # incremental re-fetches this trailing window to catch revisions
CHUNK_YEARS = 10                # keeps each API call (and each transaction) a modest size

# The upsert's comparison tuple. One place, so the revisions insert and the
# upsert can never disagree about what counts as "changed".
VALUE_COLS = ("t_max_c", "t_min_c", "t_mean_c", "precip_mm")

# CSV -> climate.locations (daily_climate has an FK to it)
def load_locations_from_csv(file_path: str) -> List[Dict[str, Any]]:
    """CSV columns: name, state, lat, lon, city_group  (as in config/cities.csv)."""
    with open(file_path, newline="", encoding="utf-8") as f:
        return [
            {
                "city_name": r["name"].strip(),
                "state_abbr": r["state"].strip(),
                "latitude": float(r["lat"]),
                "longitude": float(r["lon"]),
                "location_group": r["city_group"].strip(),
            }
            for r in csv.DictReader(f)
            if r.get("name")  # skip blank trailing rows
        ]

def upsert_locations(engine, locations: List[Dict[str, Any]]) -> Dict[Tuple[str, str], int]:
    """Insert missing cities and return {(city, state): location_id}.
    Natural key (city_name, state_abbr) is the conflict target the schema provides."""
    with engine.begin() as conn:
        for loc in locations:
            conn.execute(text("""
                INSERT INTO climate.locations
                    (city_name, state_abbr, latitude, longitude, location_group)
                VALUES (:city_name, :state_abbr, :latitude, :longitude, :location_group)
                ON CONFLICT (city_name, state_abbr) DO UPDATE
                SET latitude = EXCLUDED.latitude,
                    longitude = EXCLUDED.longitude,
                    location_group = EXCLUDED.location_group
                WHERE (climate.locations.latitude, climate.locations.longitude,
                       climate.locations.location_group)
                      IS DISTINCT FROM
                      (EXCLUDED.latitude, EXCLUDED.longitude, EXCLUDED.location_group)
            """), loc)
        rows = conn.execute(text(
            "SELECT city_name, state_abbr, location_id FROM climate.locations")).all()
    return {(r.city_name, r.state_abbr): r.location_id for r in rows}


# Run log: climate.ingest_runs (daily_climate.last_run_id has an FK to it)
def start_run(engine, mode: str, start: date, end: date) -> int:
    # Committed immediately, so a crashed run stays visible as status='running'.
    with engine.begin() as conn:
        return conn.execute(text("""
            INSERT INTO climate.ingest_runs (mode, start_date, end_date)
            VALUES (:m, :s, :e) RETURNING run_id
        """), {"m": mode, "s": start, "e": end}).scalar_one()

def finish_run(engine, run_id: int, status: str, c: Dict[str, int], error: Optional[str]):
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE climate.ingest_runs
            SET finished_at = now(), status = :st, rows_fetched = :f,
                rows_inserted = :i, rows_updated = :u, rows_rejected = :r, error_text = :err
            WHERE run_id = :id
        """), {"st": status, "f": c["fetched"], "i": c["inserted"], "u": c["updated"],
               "r": c["rejected"], "err": error, "id": run_id})


# Validation: mirror the table's CHECKs in Python
#    a DB CHECK violation aborts the WHOLE chunk. Catching bad rows here
#    sends one row to climate.rejects instead of losing ten years of data.
def _dec(v) -> Optional[Decimal]:
    if v is None:
        return None
    try:
        return Decimal(str(v))
    except InvalidOperation:
        return None

def parse_and_validate(payload: Dict[str, Any]):
    """Return (good_rows, rejects, n_unavailable).
    good_rows: {obs_date: (t_max, t_min, t_mean, precip)}
    rejects:   [(obs_date, reason, raw_dict)]
    n_unavailable: dates where EVERY variable is null (ERA5 hasn't published them yet)."""
    d = payload["daily"]
    good: Dict[date, Tuple] = {}
    rejects: List[Tuple[date, str, Dict]] = []
    unavailable = 0

    for i, day in enumerate(d["time"]):
        obs = date.fromisoformat(day)
        raw = {"obs_date": day, **{k: d[k][i] for k in
               ("temperature_2m_max", "temperature_2m_min",
                "temperature_2m_mean", "precipitation_sum")}}
        tmax, tmin, tmean, precip = (_dec(raw["temperature_2m_max"]), _dec(raw["temperature_2m_min"]),
                                     _dec(raw["temperature_2m_mean"]), _dec(raw["precipitation_sum"]))

        if all(v is None for v in (tmax, tmin, tmean, precip)):
            unavailable += 1 # not a reject: it will simply arrive on a later run
            continue
        reason = None
        if obs < ERA5_START:
            reason = "before ERA5 start"
        elif None in (tmax, tmin, tmean):
            reason = "missing temperature"
        elif tmax < tmin:
            reason = "t_max < t_min"
        elif not (tmin <= tmean <= tmax):
            reason = "t_mean outside [t_min, t_max]"
        elif not (-90 <= tmax <= 60 and -90 <= tmin <= 60):
            reason = "temperature outside plausible range"
        elif precip is not None and precip < 0:
            reason = "negative precipitation"
        if reason:
            rejects.append((obs, reason, raw))
        else:
            good[obs] = (tmax, tmin, tmean, precip)   # dict also dedupes repeated dates
    return good, rejects, unavailable

# The idempotent write -> One transaction per chunk.
# Casts match the column types, so values are rounded exactly as the table stores
# them BEFORE the IS DISTINCT FROM comparison (no false "changed" from 12.30 vs 12.3).
_VALUES_TEMPLATE = "(%s, %s::date, %s::numeric(5,2), %s::numeric(5,2), %s::numeric(5,2), %s::numeric(7,2))"

def write_chunk(engine, run_id: int, location_id: int,
                good: Dict[date, Tuple], rejects: List[Tuple[date, str, Dict]]) -> Dict[str, int]:
    counts = {"inserted": 0, "updated": 0, "rejected": 0}
    rows = [(location_id, day, *vals) for day, vals in sorted(good.items())]

    with engine.begin() as conn:                       
        cur = conn.connection.cursor() # raw psycopg2 cursor, same transaction

        if rows:
            # audit trail. Copy OLD values of rows about to change into revisions.
            # run BEFORE the upsert, or the old values are already gone.
            execute_values(cur, f"""
                INSERT INTO climate.daily_climate_revisions
                    (location_id, obs_date, run_id,
                     old_t_max_c, new_t_max_c, old_t_min_c, new_t_min_c,
                     old_t_mean_c, new_t_mean_c, old_precip_mm, new_precip_mm)
                SELECT d.location_id, d.obs_date, {int(run_id)},
                       d.t_max_c, v.t_max_c, d.t_min_c, v.t_min_c,
                       d.t_mean_c, v.t_mean_c, d.precip_mm, v.precip_mm
                FROM (VALUES %s) AS v(location_id, obs_date, t_max_c, t_min_c, t_mean_c, precip_mm)
                JOIN climate.daily_climate d
                  ON d.location_id = v.location_id AND d.obs_date = v.obs_date
                WHERE (d.t_max_c, d.t_min_c, d.t_mean_c, d.precip_mm)
                      IS DISTINCT FROM (v.t_max_c, v.t_min_c, v.t_mean_c, v.precip_mm)
            """, rows, template=_VALUES_TEMPLATE, page_size=1000)
            # (revision count is verified in SQL, not here: cur.rowcount only reflects the last page)

            # the upsert. RETURNING only yields rows that were actually written
            # (a row skipped by the WHERE returns nothing). xmax = 0 means a fresh insert;
            # nonzero means an existing row version was replaced (an update).
            returned = execute_values(cur, f"""
                INSERT INTO climate.daily_climate AS d
                    (location_id, obs_date, t_max_c, t_min_c, t_mean_c, precip_mm,
                     source_model, last_run_id)
                VALUES %s
                ON CONFLICT (location_id, obs_date) DO UPDATE
                SET t_max_c = EXCLUDED.t_max_c, t_min_c = EXCLUDED.t_min_c,
                    t_mean_c = EXCLUDED.t_mean_c, precip_mm = EXCLUDED.precip_mm,
                    fetched_at = now(), last_run_id = EXCLUDED.last_run_id
                WHERE (d.t_max_c, d.t_min_c, d.t_mean_c, d.precip_mm)
                      IS DISTINCT FROM
                      (EXCLUDED.t_max_c, EXCLUDED.t_min_c, EXCLUDED.t_mean_c, EXCLUDED.precip_mm)
                RETURNING (xmax = 0)
            """, [(*r, "era5", int(run_id)) for r in rows],
                template="(%s, %s::date, %s::numeric(5,2), %s::numeric(5,2), "
                         "%s::numeric(5,2), %s::numeric(7,2), %s, %s)",
                page_size=1000, fetch=True)
            counts["inserted"] = sum(1 for (is_new,) in returned if is_new)
            counts["updated"] = sum(1 for (is_new,) in returned if not is_new)

        # rejects, de-duplicated so a re-run does not add the same reject again.
        for day, reason, raw in rejects:
            cur.execute("""
                INSERT INTO climate.rejects (run_id, location_id, obs_date, reason, raw_payload)
                SELECT %s, %s, %s, %s, %s
                WHERE NOT EXISTS (SELECT 1 FROM climate.rejects
                                  WHERE location_id = %s AND obs_date = %s AND reason = %s)
            """, (run_id, location_id, day, reason, Json(raw), location_id, day, reason))
            counts["rejected"] += cur.rowcount
    return counts

def record_api_grid_cell(engine, location_id: int, payload: Dict[str, Any]) -> None:
    """The schema's api_lat/api_lon are the AUTHORITATIVE grid cell (its own comment says
    so). UNIQUE(api_lat, api_lon) makes the DB refuse two cities on one ERA5 cell."""
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE climate.locations SET api_lat = :la, api_lon = :lo
            WHERE location_id = :id AND (api_lat, api_lon) IS DISTINCT FROM (:la, :lo)
        """), {"la": round(payload["latitude"], 5), "lo": round(payload["longitude"], 5), "id": location_id})


# Planning: which date range does each city need?
def chunk_ranges(start: date, end: date) -> List[Tuple[date, date]]:
    out, cur = [], start
    while cur <= end:
        nxt = min(date(cur.year + CHUNK_YEARS, 1, 1) - timedelta(days=1), end)
        out.append((cur, nxt))
        cur = nxt + timedelta(days=1)
    return out

def chunk_complete(engine, location_id: int, a: date, b: date) -> bool:
    """True if every calendar day in [a, b] is already stored. Lets an interrupted or
    rate-limited backfill resume without re-spending API quota. Chunks with rejected or
    not-yet-published days never look complete, so they are simply fetched again."""
    with engine.connect() as conn:
        n = conn.execute(text("""SELECT count(*) FROM climate.daily_climate
                                 WHERE location_id = :id AND obs_date BETWEEN :a AND :b"""),
                         {"id": location_id, "a": a, "b": b}).scalar()
    return n == (b - a).days + 1

def city_start(engine, mode: str, location_id: int, backfill_start: date, end: date) -> date:
    if mode == "backfill":
        return backfill_start
    with engine.connect() as conn:
        latest = conn.execute(text(
            "SELECT MAX(obs_date) FROM climate.daily_climate WHERE location_id = :id"),
            {"id": location_id}).scalar()
    if latest is None:
        return backfill_start   # nothing loaded yet: incremental behaves like backfill
    # Re-fetch a trailing window: ERA5's newest days are preliminary and get revised.
    return min(latest - timedelta(days=REFRESH_DAYS), end)


# --------------------------------------------------------------------------
def run(mode: str, backfill_start: date, limit_cities: Optional[int], resume: bool = True) -> int:
    load_dotenv()
    engine = create_engine(
        f"postgresql://{os.environ['DB_USER']}:{os.environ['DB_PASSWORD']}"
        f"@{os.environ['DB_HOST']}:{os.environ['DB_PORT']}/{os.environ['DB_NAME']}")
    client = OpenMeteoClient(
        base_url=os.environ["OPENMETEO_BASE_URL"],
        email=os.environ["OPENMETEO_CONTACT_EMAIL"],
        timeout=float(os.environ["OPENMETEO_TIMEOUT_SECONDS"]),
        max_attempts=int(os.environ["OPENMETEO_MAX_ATTEMPTS"]),
        pause_seconds=float(os.environ["OPENMETEO_PAUSE_SECONDS"]),
    )
    return run_with(engine, client, mode, backfill_start, limit_cities,
                    os.path.join(os.path.dirname(__file__), "..", "config", "cities.csv"), resume)


def run_with(engine, client, mode, backfill_start, limit_cities, csv_path, resume: bool = True) -> int:
    """Separated from run() so tests can pass a scratch engine and a fake client."""
    end = date.today() - timedelta(days=ERA5_LAG_DAYS)
    ids = upsert_locations(engine, load_locations_from_csv(csv_path))
    cities = load_locations_from_csv(csv_path)[:limit_cities]

    plan = [(c, ids[(c["city_name"], c["state_abbr"])]) for c in cities]
    starts = {lid: city_start(engine, mode, lid, backfill_start, end) for _, lid in plan}
    run_id = start_run(engine, mode, min(starts.values()), end)

    totals = {"fetched": 0, "inserted": 0, "updated": 0, "rejected": 0}
    failures: List[str] = []

    for city, lid in plan:
        label = f"{city['city_name']}, {city['state_abbr']}"
        try:
            grid_recorded = False
            for a, b in chunk_ranges(starts[lid], end):
                if resume and mode == "backfill" and chunk_complete(engine, lid, a, b):
                    log.info("city=%s range=%s..%s already complete, skipped (no API call)", label, a, b)
                    continue
                payload = client.fetch_weather_data(city["latitude"], city["longitude"],
                                                    a.isoformat(), b.isoformat())
                if not grid_recorded:                            # once per city, on the first fetch
                    record_api_grid_cell(engine, lid, payload)
                    grid_recorded = True
                good, rejects, unavailable = parse_and_validate(payload)
                c = write_chunk(engine, run_id, lid, good, rejects)
                totals["fetched"] += len(payload["daily"]["time"])
                for k in ("inserted", "updated", "rejected"):
                    totals[k] += c[k]
                log.info("city=%s range=%s..%s good=%d rejected=%d unavailable=%d "
                         "inserted=%d updated=%d", label, a, b, len(good), len(rejects),
                         unavailable, c["inserted"], c["updated"])
        except Exception as e:  # one city's failure must not stop the others
            log.error("city=%s FAILED err=%r", label, e)
            failures.append(f"{label}: {e}")

    status = "success" if not failures else ("failed" if len(failures) == len(plan) else "partial")
    finish_run(engine, run_id, status, totals, "; ".join(failures)[:2000] or None)
    log.info("run_id=%d status=%s %s", run_id, status, totals)
    return 0 if status == "success" else 1   # nonzero exit lets cron / CI notice


def main() -> None:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--mode", choices=["backfill", "incremental"], required=True)
    p.add_argument("--start-date", type=date.fromisoformat, default=ERA5_START,
                   help="backfill start (default 1940-01-01); use a recent date for smoke tests")
    p.add_argument("--no-resume", action="store_true",
                   help="backfill: refetch chunks that are already complete (spends API quota; "
                        "use it to demonstrate that a full re-run changes nothing)")
    p.add_argument("--limit-cities", type=int, default=None, help="first N cities only (smoke tests)")
    a = p.parse_args()
    sys.exit(run(a.mode, a.start_date, a.limit_cities, resume=not a.no_resume))


if __name__ == "__main__":
    main()