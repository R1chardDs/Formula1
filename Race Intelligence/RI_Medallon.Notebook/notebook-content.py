# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "cbf6d77c-d47c-4d87-97c6-3980282da182",
# META       "default_lakehouse_name": "Lake_F1_Bronze",
# META       "default_lakehouse_workspace_id": "265d92f7-0795-4b79-b272-0e06281c49c5",
# META       "known_lakehouses": [
# META         {
# META           "id": "cbf6d77c-d47c-4d87-97c6-3980282da182"
# META         },
# META         {
# META           "id": "895b8adc-96b6-4c1a-ae38-eba7a2566e4e"
# META         },
# META         {
# META           "id": "0fb46a7a-f73d-4af7-ae4e-ec2a0a2daead"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

"""Transformación determinista de una carrera de OpenF1. Sin I/O, Spark ni estado global mutable.

La entrada ya está acotada por el orquestador a la carrera aprobada en Dim_Races.
Las fechas de disponibilidad son aproximaciones del evento, no marcas de recepción.
El escritor añade season, race_id, session_key, release_id, run_id e ingested_at.
"""
import bisect
import collections
import datetime as dt
import json
import math
import re
import statistics
import unicodedata


_RI_DRIVER = "driver_number BIGINT, driver_id STRING"
_RI_TIME = ("event_time_utc STRING, event_us BIGINT, elapsed_us BIGINT, "
            "available_at STRING, availability_basis STRING")
_RI_LAP = (f"{_RI_DRIVER}, lap_number BIGINT, {_RI_TIME}, start_us BIGINT, end_us BIGINT, "
           "lap_duration_s DOUBLE, sector_1_s DOUBLE, sector_2_s DOUBLE, sector_3_s DOUBLE, "
           "is_pit_in_lap BOOLEAN, is_pit_out_lap BOOLEAN, is_timed BOOLEAN, "
           "is_clean BOOLEAN, quality_flags STRING")
_RI_STINT = f"{_RI_DRIVER}, stint_number BIGINT, lap_start BIGINT, lap_end BIGINT, compound STRING, tyre_age_at_start BIGINT"
SCHEMAS = {
    "EventMap": ("provider STRING, meeting_key BIGINT, gp_slug STRING, circuit_key BIGINT, "
                 "circuit_name STRING, country_code STRING, local_date STRING, evidence STRING, review_status STRING"),
    "Session": ("provider STRING, meeting_key BIGINT, session_type STRING, session_name STRING, "
                "date_start_utc STRING, date_end_utc STRING, start_us BIGINT, end_us BIGINT, gmt_offset STRING"),
    "Entry": (f"{_RI_DRIVER}, driver_name STRING, driver_code STRING, team STRING, official_laps BIGINT, "
              "official_status STRING, result_laps BIGINT, dns BOOLEAN, dnf BOOLEAN, dsq BOOLEAN, "
              "gap_to_leader_raw STRING, gap_unit STRING, gap_value DOUBLE"),
    "DriverMap": (f"{_RI_DRIVER}, provider STRING, provider_name STRING, provider_code STRING, "
                  "official_name STRING, official_code STRING, provider_team STRING, official_team STRING, "
                  "country_code STRING, dob STRING, valid_from_utc STRING, valid_to_utc STRING, "
                  "evidence STRING, review_status STRING"),
    "DriverLap": (_RI_LAP + ", i1_speed_kmh DOUBLE, i2_speed_kmh DOUBLE, st_speed_kmh DOUBLE"),
    "Stint": _RI_STINT + ", source_lap_end BIGINT, clipped BOOLEAN",
    "PitEvent": (f"{_RI_DRIVER}, {_RI_TIME}, stop_number BIGINT, lap_number BIGINT, "
                 "pit_duration_s DOUBLE, lane_duration_s DOUBLE, stop_duration_s DOUBLE, "
                 "official_lap BIGINT, official_pit_s DOUBLE"),
    "Weather": (f"{_RI_TIME}, sequence_number BIGINT, air_temperature_c DOUBLE, track_temperature_c DOUBLE, "
                "humidity_pct DOUBLE, pressure_mbar DOUBLE, rainfall BOOLEAN, wind_speed_mps DOUBLE, wind_direction_deg DOUBLE"),
    "RaceControl": (f"{_RI_TIME}, sequence_number BIGINT, {_RI_DRIVER}, lap_number BIGINT, category STRING, "
                    "flag STRING, scope STRING, sector BIGINT, message STRING"),
    "PositionChange": f"{_RI_TIME}, sequence_number BIGINT, {_RI_DRIVER}, position_number BIGINT",
    "LapFact": (_RI_LAP + ", stint_number BIGINT, compound STRING, tyre_age_at_lap_start BIGINT, "
                "position_at_start BIGINT, position_age_s DOUBLE, weather_time_utc STRING, weather_age_s DOUBLE, "
                "weather_stale BOOLEAN, air_temperature_c DOUBLE, track_temperature_c DOUBLE, rainfall BOOLEAN, "
                "neutralized_at_start BOOLEAN, caution_during_lap BOOLEAN"),
    "StintFact": (_RI_STINT + ", lap_count BIGINT, timed_laps BIGINT, clean_laps BIGINT, "
                  "best_clean_lap_s DOUBLE, median_clean_lap_s DOUBLE"),
}
_RI_CORE = ("sessions", "drivers", "laps", "stints", "pit", "weather", "race_control", "position", "session_result")
_RI_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
_RI_WEATHER_TTL_S = 120  # Dos intervalos nominales de un minuto. No se imputa clima.
# Equivalencias auditadas en el piloto. El número del meeting no identifica una carrera de Gold.
_RI_EVENTS = {
    (2025, 1256): ("japan", "JPN", "suzuka", "2025-04-06"),
    (2024, 1240): ("great-britain", "GBR", "silverstone", "2024-07-07"),
    (2025, 1259): ("miami", "USA", "miami", "2025-05-04"),
}
# Nombre oficial, código del GP, pista normalizada, fecha local y claves de OpenF1.
# Conservar meeting_key y race_id por separado aunque sus valores coincidan este año.
# El GP de Bahréin se celebró en Sepang (Malasia). No usar BRN para inferir la sede.
_RI_2026 = {
    1279: ("australia", "AUS", "melbourne", "2026-03-08", 11234, 1279, 10),
    1280: ("china", "CHN", "shanghai", "2026-03-15", 11245, 1280, 49),
    1281: ("japan", "JPN", "suzuka", "2026-03-29", 11253, 1281, 46),
    1284: ("miami", "USA", "miami", "2026-05-03", 11280, 1284, 151),
    1285: ("canada", "CAN", "montreal", "2026-05-24", 11291, 1285, 23),
    1286: ("monaco", "MON", "monte carlo", "2026-06-07", 11299, 1286, 22),
    1287: ("barcelona-catalunya", "ESP", "catalunya", "2026-06-14", 11307, 1287, 15),
    1288: ("austria", "AUT", "spielberg", "2026-06-28", 11315, 1288, 19),
    1289: ("great-britain", "GBR", "silverstone", "2026-07-05", 11326, 1289, 2),
    1290: ("belgium", "BEL", "spa francorchamps", "2026-07-19", 11334, 1290, 7),
    1291: ("hungary", "HUN", "hungaroring", "2026-07-26", 11342, 1291, 4),
    1292: ("netherlands", "NED", "zandvoort", "2026-08-23", 11353, 1292, 55),
    1293: ("italy", "ITA", "monza", "2026-09-06", 11361, 1293, 39),
    1294: ("spain", "ESP", "madring", "2026-09-13", 11369, 1294, 153),
    1295: ("azerbaijan", "AZE", "baku", "2026-09-26", 11377, 1295, 144),
    1308: ("bahrain", "BRN", "kuala lumpur", "2026-10-04", 11731, 1308, 12),
    1296: ("singapore", "SGP", "singapore", "2026-10-11", 11388, 1296, 61),
    1297: ("united-states", "USA", "austin", "2026-10-25", 11396, 1297, 9),
    1298: ("mexico", "MEX", "mexico city", "2026-11-01", 11404, 1298, 65),
    1299: ("brazil", "BRA", "interlagos", "2026-11-08", 11412, 1299, 14),
    1300: ("las-vegas", "USA", "las vegas", "2026-11-21", 11420, 1300, 152),
    1301: ("qatar", "QAT", "lusail", "2026-11-29", 11428, 1301, 150),
    1302: ("abu-dhabi", "UAE", "yas marina circuit", "2026-12-06", 11436, 1302, 70),
}
_RI_EVENTS.update({(2026, rid): ref[:4] for rid, ref in _RI_2026.items()})
_RI_ALIASES = {
    "alex albon": "alexander albon", "andrea kimi antonelli": "kimi antonelli",
    "guanyu zhou": "zhou guanyu",
}
_RI_TEAMS = {
    "red bull racing honda rbpt": "red bull racing", "rb honda rbpt": "rb",
    "aston martin aramco mercedes": "aston martin", "aston martin aramco": "aston martin",
    "haas ferrari": "haas f1 team", "haas": "haas f1 team", "alpine renault": "alpine",
    "mclaren mercedes": "mclaren", "williams mercedes": "williams", "kick sauber ferrari": "kick sauber",
}


class _RIInvalid(ValueError):
    """Solo códigos y métricas internos en los mensajes de control."""


def _med_require(condition, code, detail="invalid=1"):
    if not condition:
        raise _RIInvalid(code, detail)


def _med_text(value):
    if value is None:
        return None
    _med_require(isinstance(value, str), "invalid_text")
    return value.strip() or None


def _med_norm(value):
    value = unicodedata.normalize("NFKD", _med_text(value) or "").casefold()
    return " ".join(re.findall(r"[a-z0-9]+", "".join(c for c in value if not unicodedata.combining(c))))


def _med_int(value, minimum=1, maximum=2**63-1):
    _med_require(not isinstance(value, bool) and re.fullmatch(r"[+-]?[0-9]{1,19}", str(value)), "invalid_integer")
    n = int(value)
    _med_require(minimum <= n <= maximum, "integer_out_of_range")
    return n


def _med_float(value, positive=False):
    if value is None:
        return None
    _med_require(not isinstance(value, bool), "invalid_number")
    n = float(value)
    _med_require(math.isfinite(n) and (not positive or n > 0), "invalid_number")
    return n


def _med_bool(value):
    if value is None or type(value) is bool:
        return value
    _med_require(type(value) is int and value in (0, 1), "invalid_boolean")
    return bool(value)


def _med_us(value):
    stamp = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    _med_require(stamp.utcoffset() is not None, "timezone_missing")
    return (stamp - _RI_EPOCH) // dt.timedelta(microseconds=1)


def _med_utc(us):
    if us is not None:
        return (_RI_EPOCH + dt.timedelta(microseconds=us)).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _med_timing(us, origin):
    return dict(event_time_utc=_med_utc(us), event_us=us, elapsed_us=us-origin if us is not None else None,
                available_at=_med_utc(us), availability_basis="event_proxy" if us is not None else "unknown")


def _med_unique(rows, key, code):
    index = {}
    for r in rows:
        k = key(r)
        _med_require(k not in index, code, "duplicates=1")
        index[k] = r
    return index


def _med_gap(raw):
    if raw is None:
        return None, None, None
    text = str(raw).strip()
    laps = re.fullmatch(r"\+?(\d+)\s+LAPS?", text, re.I)
    if laps:
        return text, "laps", float(laps[1])
    if re.fullmatch(r"\+?\d+(?:\.\d+)?", text):
        return text, "seconds", _med_float(text)
    return text, "unknown", None


def _med_event(season, race_id, session_key, raw, official, pit_official, silver, record):
    for key in _RI_CORE:
        _med_require(isinstance(raw.get(key), list) and all(isinstance(r, dict) for r in raw[key]),
                    "invalid_source", f"dataset={key}")
    _med_require(len(raw["sessions"]) == 1 and official, "event_scope")
    evt = raw["sessions"][0]
    _med_require(_med_int(evt["year"]) == season and evt["session_name"] == evt["session_type"] == "Race"
                and not _med_bool(evt.get("is_cancelled")), "event_identity")
    meeting = _med_int(evt["meeting_key"])
    for key in _RI_CORE:
        _med_require(all(_med_int(r["session_key"]) == session_key and _med_int(r["meeting_key"]) == meeting
                        for r in raw[key]), "provider_scope", f"dataset={key}")
    for row in [*official, *pit_official]:
        _med_require(_med_int(row["Season"]) == season and _med_int(row["Race_Id"]) == race_id, "official_scope")
    slugs = {_med_text(r.get("Gp_Slug")) for r in official}
    _med_require(len(slugs) == 1, "official_slug")
    slug = slugs.pop()
    start, end = _med_us(evt["date_start"]), _med_us(evt["date_end"])
    offset = evt["gmt_offset"]
    _med_require(re.fullmatch(r"[+-]?\d{2}:[0-5]\d:[0-5]\d", offset) and end > start, "session_window")
    h, m, s = map(int, offset.lstrip("+-").split(":"))
    _med_require(h <= 14, "gmt_offset")
    delta = dt.timedelta(hours=h, minutes=m, seconds=s) * (-1 if offset.startswith("-") else 1)
    local_date = (_RI_EPOCH + dt.timedelta(microseconds=start) + delta).date().isoformat()
    country, circuit = _med_text(evt["country_code"]), _med_text(evt["circuit_short_name"])
    _med_require(country and circuit and int(local_date[:4]) == season, "event_metadata")
    reference = _RI_EVENTS.get((season, race_id))
    if reference:
        _med_require((slug, country, _med_norm(circuit), local_date) == reference, "event_crosswalk")
    evidence = "catalog+country+circuit+local_date" if reference else "catalog_external+session_scope"
    if season == 2026:
        ref = _RI_2026.get(race_id)
        _med_require(ref and (session_key, meeting, _med_int(evt["circuit_key"])) == ref[4:],
                     "session_meeting_circuit", f"race={race_id}")
        evidence += "+session+meeting+circuit_key"
        override = {1287: "Barcelona-Catalunya", 1294: "Madring", 1308: "Sepang, Malaysia"}.get(race_id)
        if override:
            evidence += "+venue=" + override
            record("venue_reference", "WARN", "use_EventMap=" + override + " dbo_track_key_unreliable=1")
    silver["EventMap"].append(dict(provider="OpenF1", meeting_key=meeting, gp_slug=slug,
        circuit_key=_med_int(evt["circuit_key"]), circuit_name=circuit, country_code=country,
        local_date=local_date, evidence=evidence, review_status="matched" if reference else "external"))
    silver["Session"].append(dict(provider="OpenF1", meeting_key=meeting, session_type="R", session_name="Race",
        date_start_utc=_med_utc(start), date_end_utc=_med_utc(end), start_us=start, end_us=end, gmt_offset=offset))
    record("event_identity", "PASS", f"meeting_key={meeting} session_key={session_key}")
    return start, end


def _med_entries(session_key, raw, official, start, end, silver, record):
    results = _med_unique(official, lambda r: _med_int(r["Car_Number"]), "duplicate_official")
    drivers = _med_unique(raw["drivers"], lambda r: _med_int(r["driver_number"]), "duplicate_driver")
    standings = _med_unique(raw["session_result"], lambda r: _med_int(r["driver_number"]), "duplicate_result")
    _med_require(results.keys() == drivers.keys() == standings.keys(), "driver_roster",
                f"official={len(results)} drivers={len(drivers)} results={len(standings)}")
    identities, counts, seen = {}, {}, set()
    dns_count = gaps_unknown = incomplete = 0
    for n in sorted(results):
        o, p, r = results[n], drivers[n], standings[n]
        names = [_med_text(o["Driver_Name"]), _med_text(p.get("full_name")) or
                 " ".join(filter(None, [_med_text(p.get("first_name")), _med_text(p.get("last_name"))]))]
        a, b = (_med_norm(v) for v in names)
        a, b = _RI_ALIASES.get(a, a), _RI_ALIASES.get(b, b)
        _med_require(a and a == b and a not in seen, "driver_name", f"driver={n}")
        seen.add(a)
        evidence = ["number", "name"]
        for label, official_key, raw_key, aliases in (
            ("code", "Driver_Code", "name_acronym", {}), ("team", "Team", "team_name", _RI_TEAMS)):
            src, dst = _med_norm(o.get(official_key)), _med_norm(p.get(raw_key))
            if src and dst:
                _med_require(aliases.get(src, src) == aliases.get(dst, dst), "driver_"+label, f"driver={n}")
                evidence.append(label)
        _med_require(len(evidence) >= 3, "driver_evidence", f"driver={n}")
        incomplete += int(len(evidence) < 4)
        # No inferir nacionalidad por el país del GP. DOB no está en Races_Results.
        dob = o.get("DOB")
        if dob is not None:
            dob = dt.date.fromisoformat(str(dob)[:10]).isoformat()
        identity = dict(driver_number=n, driver_id=f"openf1:{session_key}:{n}")
        identities[n] = identity
        silver["DriverMap"].append(dict(**identity, provider="OpenF1", provider_name=names[1],
            provider_code=_med_text(p.get("name_acronym")), official_name=names[0],
            official_code=_med_text(o.get("Driver_Code")), provider_team=_med_text(p.get("team_name")),
            official_team=_med_text(o.get("Team")), country_code=_med_text(p.get("country_code")), dob=dob,
            valid_from_utc=_med_utc(start), valid_to_utc=_med_utc(end), evidence="+".join(evidence), review_status="matched"))
        count = _med_int(o["Laps"], 0, 1000)
        measured = _med_int(r["number_of_laps"], 0, 1000)
        dns = _med_bool(r.get("dns"))
        status = _med_text(o.get("Status"))
        _med_require(count == measured, "result_laps", f"driver={n} official={count} provider={measured}")
        if dns or status == "DNS":
            _med_require(count == 0 and dns is not False and status in ("DNS", None), "dns_conflict", f"driver={n}")
            dns_count += 1
        counts[n] = count
        raw_gap, unit, gap = _med_gap(r.get("gap_to_leader"))
        gaps_unknown += int(unit == "unknown")
        silver["Entry"].append(dict(**identity, driver_name=names[0], driver_code=_med_text(o.get("Driver_Code")),
            team=_med_text(o.get("Team")), official_laps=count, official_status=status, result_laps=measured,
            dns=dns, dnf=_med_bool(r.get("dnf")), dsq=_med_bool(r.get("dsq")),
            gap_to_leader_raw=raw_gap, gap_unit=unit, gap_value=gap))
    record("drivers", "WARN" if incomplete else "PASS", f"matched={len(results)} partial_evidence={incomplete}")
    record("dns", "WARN" if dns_count else "PASS", f"count={dns_count}")
    record("gap_units", "WARN" if gaps_unknown else "PASS", f"unknown={gaps_unknown}")
    return identities, counts

def _med_ranges(pairs):
    """Comprime los huecos sin perder pilotos o los extremos de cada tramo."""
    spans = []
    for n, lap in sorted(pairs):
        if spans and spans[-1][0] == n and spans[-1][2] + 1 == lap:
            spans[-1][2] = lap
        else:
            spans.append([n, lap, lap])
    return ",".join(f"{n}/{i}" if i == j else f"{n}/{i}-{j}" for n, i, j in spans)[:400]


def _med_lap_index(raw, counts, record):
    expected = {(n, lap) for n, total in counts.items() for lap in range(1, total+1)}
    _med_require(expected, "empty_race")
    actual = _med_unique(raw["laps"], lambda r: (_med_int(r["driver_number"]), _med_int(r["lap_number"], 0)),
                        "duplicate_lap")
    _med_require(all(n in counts for n, _ in actual), "unknown_lap_driver")
    missing, extra = expected - actual.keys(), actual.keys() - expected
    record("lap_coverage", "FAIL" if missing else "PASS",
           f"expected={len(expected)} matched={len(expected)-len(missing)} missing={len(missing)} extra={len(extra)}"
           + (" gaps="+_med_ranges(missing) if missing else ""))
    record("extra_laps", "WARN" if extra else "PASS", f"excluded={len(extra)} keys={_med_ranges(extra)}")
    return {key: actual[key] for key in sorted(expected & actual.keys())}


def _med_stints(raw, ids, counts, silver, record):
    source = _med_unique(raw["stints"], lambda r: (_med_int(r["driver_number"]), _med_int(r["stint_number"])),
                        "duplicate_stint")
    index, previous = {}, {}
    clipped = unknown = 0
    empty = []
    for n, k in sorted(source):
        _med_require(n in ids, "unknown_stint_driver")
        row = source[n, k]
        start, end = _med_int(row["lap_start"]), _med_int(row["lap_end"],0)
        if start == end + 1 and raw.get("sessions") and raw["sessions"][0]["year"] == 2026:
            # Un intervalo vacío no ocupa ninguna vuelta. Queda solo en Bronze.
            # Se verifica igualmente que las demás tandas cubran todas las vueltas oficiales.
            empty.append((n, k))
            continue
        _med_require(start <= end, "stint_range", f"driver={n} stint={k}")
        if end > counts[n]:
            clipped += 1
        if start > counts[n]:
            continue
        last = min(counts[n], end)
        _med_require(previous.get(n, 0) < start, "stint_overlap", f"driver={n} stint={k}")
        previous[n] = last
        compound = (_med_text(row.get("compound")) or "").upper() or None
        unknown += int(compound in (None, "UNKNOWN"))
        age = row.get("tyre_age_at_start")
        stint = dict(**ids[n], stint_number=k, lap_start=start, lap_end=last, compound=compound,
                     tyre_age_at_start=_med_int(age, 0) if age is not None else None)
        silver["Stint"].append(dict(**stint, source_lap_end=row.get("_original_end",end), clipped=end != last))
        for lap in range(start, last+1):
            index[n, lap] = stint
    missing = sum(counts.values()) - len(index)
    if empty:
        record("empty_stints","WARN",f"excluded={len(empty)} driver_stint={_med_ranges(empty)}")
    record("stints", "FAIL" if missing else "WARN" if clipped or unknown else "PASS",
           f"missing={missing} clipped_or_excluded={clipped} unknown_compound={unknown}")
    return index


def _med_official_pits(raw, official, ids, start, silver, record):
    """Ante diferencias solo usar paradas de F1 probadas por reloj de vuelta y por la salida de boxes."""
    ref = silver["Session"][0]
    offset = ref["gmt_offset"]
    h, m, s = map(int, offset.lstrip("+-").split(":"))
    delta = dt.timedelta(hours=h, minutes=m, seconds=s) * (-1 if offset.startswith("-") else 1)
    day = (_RI_EPOCH + dt.timedelta(microseconds=start) + delta).date()
    laps = _med_unique(raw["laps"], lambda p: (_med_int(p["driver_number"]), _med_int(p["lap_number"],0)), "duplicate_lap")
    provider = collections.defaultdict(list)
    for p in raw["pit"]:
        provider[_med_int(p["driver_number"]), _med_int(p["lap_number"],0)].append(p)
    _med_require(official, "no_official_pits")
    prior, pit_laps, joined, missing, gaps = {}, set(), 0, 0, 0
    for (n, k), row in sorted(official.items()):
        lap = _med_int(row["Lap"])
        number, last_lap = prior.get(n, (0,0))
        _med_require(n in ids and lap > last_lap, "official_pit_order", f"driver={n} stop={k}")
        gaps += int(k != number + 1)
        prior[n] = k,lap
        before, after = laps.get((n,lap)), laps.get((n,lap+1))
        _med_require(before and after and _med_bool(after.get("is_pit_out_lap")) is True,
                     "official_pit_out", f"driver={n} lap={lap}")
        duration = _med_float(row["Pit_Secs"], positive=True)
        _med_require(duration and before.get("date_start") and after.get("date_start") and before.get("lap_duration"),
                     "official_pit_clock", f"driver={n} lap={lap}")
        lo = _med_us(before["date_start"])
        hi = min(_med_us(after["date_start"]), lo + round(_med_float(before["lap_duration"],positive=True)*1e6))
        clock = dt.time.fromisoformat(str(row["Time_Of_Day"]))
        _med_require(clock.tzinfo is None, "pit_local_time")
        stamp = dt.datetime.combine(day,clock,tzinfo=dt.timezone.utc)-delta
        times = [(stamp+dt.timedelta(days=d)-_RI_EPOCH)//dt.timedelta(microseconds=1) for d in (-1,0,1)]
        fits = [x for x in times if lo <= x < hi]
        _med_require(len(fits)==1, "official_pit_clock", f"driver={n} lap={lap}")
        us = fits[0]
        candidates = [p for p in provider[n,lap] if p.get("lane_duration") is not None
                      and round(_med_float(p["lane_duration"],positive=True)*1000) == round(duration*1000)]
        p = candidates[0] if len(candidates)==1 else {}
        joined += int(bool(p))
        stop = _med_float(p.get("stop_duration"))
        missing += int(stop is None)
        timing = _med_timing(us,start)
        timing.update(availability_basis="official_entry_1s+openf1" if p else "official_entry_1s",
                      available_at=_med_utc(us+round(duration*1e6)))
        silver["PitEvent"].append(dict(**ids[n],**timing,stop_number=k,lap_number=lap,
              pit_duration_s=_med_float(p.get("pit_duration")),lane_duration_s=_med_float(p.get("lane_duration")),
              stop_duration_s=stop,official_lap=lap,official_pit_s=duration))
        pit_laps.add((n,lap))
    record("pit_reconciliation","WARN",f"official={len(official)} openf1={len(raw['pit'])} matched={joined} "
           f"official_only={len(official)-joined} excluded_provider={len(raw['pit'])-joined} numbering_gaps={gaps}")
    record("pit_sequence","WARN" if missing else "PASS",f"verified_clock_exit={len(pit_laps)} missing_stop_duration={missing}")
    return pit_laps


def _med_pits(raw, pit_official, ids, start, silver, record):
    official = _med_unique(pit_official, lambda p: (_med_int(p["Car_Number"]), _med_int(p["Stops"])), "duplicate_official_pit")
    if raw["sessions"][0]["year"] == 2026:
        counts = collections.Counter()
        same = bool(official) and len(official)==len(raw["pit"])
        for p in sorted(raw["pit"],key=lambda p:_med_us(p["date"])):
            n = _med_int(p["driver_number"])
            counts[n] += 1
            ref = official.get((n,counts[n]))
            same = (same and ref and ref["Lap"]==p["lap_number"] and ref["Pit_Secs"] is not None
                    and p.get("lane_duration") is not None
                    and round(float(ref["Pit_Secs"])*1000)==round(float(p["lane_duration"])*1000))
        if not same:
            return _med_official_pits(raw,official,ids,start,silver,record)
    events = _med_unique(raw["pit"], lambda p: (_med_int(p["driver_number"]), _med_us(p["date"])), "duplicate_pit")
    sequence = collections.Counter()
    pit_laps = set()
    missing_stop = 0
    for n, us in sorted(events):
        sequence[n] += 1
        k = sequence[n]
        p, ref = events[n, us], official.get((n, k))
        lap = _med_int(p["lap_number"])
        _med_require(n in ids and ref and lap == _med_int(ref["Lap"]), "pit_sequence", f"driver={n} stop={k}")
        pit_laps.add((n, lap))
        stop = _med_float(p.get("stop_duration"))
        missing_stop += int(stop is None)
        silver["PitEvent"].append(dict(**ids[n], **_med_timing(us, start), stop_number=k, lap_number=lap,
            pit_duration_s=_med_float(p.get("pit_duration")), lane_duration_s=_med_float(p.get("lane_duration")),
            stop_duration_s=stop, official_lap=lap, official_pit_s=_med_float(ref.get("Pit_Secs"))))
    _med_require(len(events) == len(official), "pit_count", f"official={len(official)} observed={len(events)}")
    record("pit_sequence", "WARN" if missing_stop else "PASS", f"matched={len(events)} missing_stop_duration={missing_stop}")
    if raw["sessions"][0]["year"] == 2026:
        pairs = [(p["official_pit_s"],p["lane_duration_s"]) for p in silver["PitEvent"]]
        unknown = sum(a is None or b is None for a,b in pairs)
        mismatched = sum(abs(a-b)>0.001001 for a,b in pairs if a is not None and b is not None)
        record("pit_lane_seconds", "WARN" if unknown or mismatched else "PASS",
               f"total={len(pairs)} missing={unknown} diff_gt_1ms={mismatched}")
    return pit_laps


def _med_observations(raw, ids, start, silver, record):
    positions = collections.defaultdict(list)
    for ds, table in (("weather", "Weather"), ("position", "PositionChange"), ("race_control", "RaceControl")):
        rows = sorted(raw[ds], key=lambda r: (_med_us(r["date"]), json.dumps(r, sort_keys=True, allow_nan=False)))
        seq, seen = collections.Counter(), set()
        for row in rows:
            us = _med_us(row["date"])
            n = _med_int(row["driver_number"]) if row.get("driver_number") is not None else None
            _med_require(n is None or n in ids, "unknown_observation_driver", f"dataset={ds}")
            seq[us, n] += 1
            event = dict(**_med_timing(us, start), sequence_number=seq[us, n])
            if ds == "weather":
                _med_require(seq[us, n] == 1 and n is None, "duplicate_weather")
                event.update(air_temperature_c=_med_float(row.get("air_temperature")),
                    track_temperature_c=_med_float(row.get("track_temperature")), humidity_pct=_med_float(row.get("humidity")),
                    pressure_mbar=_med_float(row.get("pressure")), rainfall=_med_bool(row.get("rainfall")),
                    wind_speed_mps=_med_float(row.get("wind_speed")), wind_direction_deg=_med_float(row.get("wind_direction")))
            elif ds == "position":
                _med_require(n is not None and seq[us, n] == 1, "position_key")
                event.update(**ids[n], position_number=_med_int(row["position"]))
                positions[n].append(event)
            else:
                identity = ids.get(n, dict(driver_number=None, driver_id=None))
                event.update(**identity, lap_number=_med_int(row["lap_number"], 0) if row.get("lap_number") is not None else None,
                    category=_med_text(row.get("category")), flag=_med_text(row.get("flag")),
                    scope=_med_text(row.get("scope")), sector=_med_int(row["sector"], 0) if row.get("sector") is not None else None,
                    message=_med_text(row.get("message")))
                key = tuple((k, v) for k, v in event.items() if k != "sequence_number")
                _med_require(key not in seen, "duplicate_control")
                seen.add(key)
            silver[table].append(event)
        record(ds, "PASS" if rows else "WARN", f"rows={len(rows)}")
    return positions


def _med_control_states(messages):
    """Intervalos de cautela por pista/sector, sin cerrar SC con el anuncio de final inminente."""
    states, active = [], set()
    for event in messages:
        text = (event["message"] or "").strip().upper()
        flag = (event["flag"] or "").upper()
        scope = (event["scope"] or "").upper()
        if "SAFETY CAR DEPLOYED" in text or text == "VSC DEPLOYED":
            active.add("sc")
        if flag == "RED":
            active.add("red")
        if "YELLOW" in flag:
            active.add(("yellow", event["sector"]))
        if scope == "SECTOR" and flag in ("CLEAR", "GREEN"):
            active.discard(("yellow", event["sector"]))
        if scope == "TRACK" and flag in ("CLEAR", "GREEN"):
            active.clear()
        states.append((event["event_us"], bool(active & {"sc", "red"}), bool(active)))
    return states


def _med_asof(records, us):
    if us is None:
        return None
    idx = bisect.bisect_right(records, us, key=lambda row: row["event_us"]) - 1
    return records[idx] if idx >= 0 else None


def _med_facts(laps, stints, pit_laps, positions, ids, start, silver, gold, record):
    weather = silver["Weather"]
    reconciled = any(r["availability_basis"].startswith("official_entry") for r in silver["PitEvent"])
    states = _med_control_states(silver["RaceControl"])
    control_times = [r[0] for r in states]
    groups = collections.defaultdict(list)
    missing_weather = stale_weather = untimed = missing_start = 0
    overlaps = gaps = 0
    last_start = {}
    for (n, lap), row in laps.items():
        us = _med_us(row["date_start"]) if row.get("date_start") else None
        duration = _med_float(row.get("lap_duration"), positive=True)
        end = us + round(duration * 1_000_000) if us is not None and duration is not None else None
        if us is not None:
            _med_require(n not in last_start or last_start[n] < us, "lap_time_order", f"driver={n} lap={lap}")
            last_start[n] = us
        timing = _med_timing(us, start)
        timing.update(available_at=_med_utc(end), availability_basis="lap_end_proxy" if end is not None else "unknown")
        # start_us y end_us delimitan la ventana semiabierta de señales, sin contar dos
        # veces las muestras de frontera. El cronómetro y su disponibilidad no se alteran.
        following = laps.get((n, lap+1), {}).get("date_start")
        if following and end is not None:
            next_start = _med_us(following)
            overlaps += int(end > next_start)
            gaps += int(end < next_start)
            end = min(end, next_start)
        untimed += int(duration is None)
        missing_start += int(us is None)
        w, pos = _med_asof(weather, us), _med_asof(positions[n], us)
        age = (us-w["event_us"])/1e6 if w else None
        stale = age > _RI_WEATHER_TTL_S if w else None
        stale_weather += int(bool(stale))
        missing_weather += int(w is None)
        current = w if w and not stale else {}
        neutralized = caution = None
        if us is not None and states:
            idx = bisect.bisect_right(control_times, us)
            neutralized = states[idx-1][1] if idx else None
            if end is not None:
                cutoff = bisect.bisect_left(control_times, end)
                caution = any(x[2] for x in states[max(0, idx-1):cutoff]) if idx else None
        pit_in = (n, lap) in pit_laps
        pit_out = _med_bool(row.get("is_pit_out_lap"))
        sectors = [_med_float(row.get(f"duration_sector_{i}"), positive=True) for i in range(1, 4)]
        flags = [label for condition, label in (
            (lap == 1, "START"), (duration is None, "NO_DURATION"), (us is None, "NO_START"),
            (reconciled and not pit_in and laps.get((n, lap+1),{}).get("is_pit_out_lap") is True, "PIT_REVIEW"),
            (None in sectors, "INCOMPLETE_SECTORS"), (pit_in, "PIT_IN"),
            (pit_out or (n, lap-1) in pit_laps, "PIT_OUT"), (pit_out is None, "UNKNOWN_PIT_OUT"),
            (caution, "CAUTION"), (caution is None, "UNKNOWN_CONTROL")
        ) if condition]
        flags.extend(row.get("_ri_flags",()))
        base = dict(**ids[n], **timing, lap_number=lap, start_us=us, end_us=end, lap_duration_s=duration,
            sector_1_s=sectors[0], sector_2_s=sectors[1], sector_3_s=sectors[2],
            is_pit_in_lap=pit_in, is_pit_out_lap=pit_out, is_timed=duration is not None,
            is_clean=not flags, quality_flags="|".join(flags) or "OK")
        silver["DriverLap"].append(dict(**base, i1_speed_kmh=_med_float(row.get("i1_speed")),
            i2_speed_kmh=_med_float(row.get("i2_speed")), st_speed_kmh=_med_float(row.get("st_speed"))))
        stint = stints[n, lap]
        groups[n, stint["stint_number"]].append(base)
        tyre = stint["tyre_age_at_start"]
        gold["LapFact"].append(dict(**base, stint_number=stint["stint_number"], compound=stint["compound"],
            tyre_age_at_lap_start=tyre+lap-stint["lap_start"] if tyre is not None else None,
            position_at_start=pos["position_number"] if pos else None, position_age_s=(us-pos["event_us"])/1e6 if pos else None,
            weather_time_utc=w["event_time_utc"] if w else None, weather_age_s=age, weather_stale=stale,
            air_temperature_c=current.get("air_temperature_c"), track_temperature_c=current.get("track_temperature_c"),
            rainfall=current.get("rainfall"), neutralized_at_start=neutralized, caution_during_lap=caution))
    for stint in silver["Stint"]:
        group = groups[stint["driver_number"], stint["stint_number"]]
        clean = [r["lap_duration_s"] for r in group if r["is_clean"]]
        basis = {k:v for k, v in stint.items() if k not in ("source_lap_end", "clipped")}
        gold["StintFact"].append(dict(**basis, lap_count=len(group), timed_laps=sum(r["is_timed"] for r in group),
            clean_laps=len(clean), best_clean_lap_s=min(clean, default=None),
            median_clean_lap_s=float(statistics.median(clean)) if clean else None))
    record("lap_timing", "WARN" if untimed or missing_start else "PASS",
           f"untimed={untimed} missing_start={missing_start}")
    record("lap_windows", "WARN" if gaps or overlaps else "PASS",
           f"overlaps_clipped={overlaps} gaps_unassigned={gaps}")
    record("weather_asof", "WARN" if missing_weather or stale_weather else "PASS",
           f"missing={missing_weather} stale={stale_weather} max_age_s={_RI_WEATHER_TTL_S}")


def build_core(season: int, race_id: int, session_key: int, raw: dict[str, list[dict]],
               official: list[dict], pit_official: list[dict]) -> dict:
    """Devuelve una versión íntegra o una cuarentena sin hechos. Bronze retiene el origen completo."""
    checks = []
    gold = {"LapFact": [], "StintFact": []}
    silver = {name: [] for name in SCHEMAS if name not in gold}

    def record(code, status, detail):
        checks.append(dict(code=code, status=status, detail=detail))

    def valid():
        return not any(c["status"] == "FAIL" for c in checks)

    try:
        season, race_id, session_key = map(_med_int, (season, race_id, session_key))
        start, end = _med_event(season, race_id, session_key, raw, official, pit_official, silver, record)
        ids, counts = _med_entries(session_key, raw, official, start, end, silver, record)
        laps = _med_lap_index(raw, counts, record)
        stints = _med_stints(raw, ids, counts, silver, record)
        pit_laps = _med_pits(raw, pit_official, ids, start, silver, record)
        positions = _med_observations(raw, ids, start, silver, record)
        if valid():
            _med_facts(laps, stints, pit_laps, positions, ids, start, silver, gold, record)
    except _RIInvalid as err:
        record(err.args[0], "FAIL", err.args[1])
    except (KeyError, ValueError, TypeError, AttributeError, OverflowError) as err:
        record("invalid_source", "FAIL", f"kind={type(err).__name__}")
    if not valid():
        for rows in [*silver.values(), *gold.values()]:
            rows.clear()
    return dict(silver=silver, gold=gold, checks=checks, publishable=valid())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Persistencia Delta. Nunca se reemplaza un lakehouse o una tabla completa.
from delta.tables import DeltaTable
import re

RI_MAP={(2025,1256):10006,(2024,1240):9558,(2025,1259):10033}
RI_MAP.update({(2026, rid): ref[4] for rid, ref in _RI_2026.items()})

def ri_version(c):
    # Las transformaciones y las huellas del piloto histórico siguen vigentes.
    if c.get("recovery") or c.get("profile")=="identities":return "ri-1.3.0"
    if c.get("empty_stints"):return "ri-1.2.1"
    if c.get("pit_reconciliation"):return "ri-1.2.0"
    return "ri-1.1.0" if c["season"] == 2026 else RI_CODE

RI_SCOPE="season INT, race_id INT, session_key INT, profile STRING, run_id STRING, release_id STRING, ingested_at STRING"
RI_QUERY="work_key STRING, dataset STRING, query_json STRING, version STRING, source_path STRING, sha256 STRING, logical_hash STRING"
RI_DDL={
    "LoadRun": "status STRING, mode STRING, started_at STRING, ended_at STRING, elapsed_s DOUBLE, request_count INT, cache_count INT, raw_bytes BIGINT, compressed_bytes BIGINT, max_minutes INT, max_requests INT, code_version STRING, diagnostic STRING, metrics_json STRING, reason STRING",
    "WorkItem": RI_QUERY+", status STRING, expires_at STRING, next_attempt STRING",
    "Attempt": RI_QUERY+", started_at STRING, ended_at STRING, http_code INT, outcome STRING, raw_bytes BIGINT, compressed_bytes BIGINT, row_count BIGINT, schema_hash STRING",
    "Release": "code_version STRING, core_id STRING, summary_json STRING",
    "SessionQuality":"code STRING, status STRING, detail STRING"
}
RI_KNOWN=set()
RI_PATHS={}
def ri_name(layer,name):
    if name not in RI_DDL and name not in SCHEMAS:raise ValueError("Tabla no declarada")
    return RI_LAKES[layer]+".ri."+name

def ri_read(layer,name,release):
    if not re.fullmatch("[a-f0-9]{64}",release):raise ValueError("Versión inválida")
    return [r.asDict() for r in spark.table(ri_name(layer,name)).where("release_id='"+release+"'").collect()]

def ri_path(table):
    if table not in RI_PATHS:
        p=spark.sql("DESCRIBE DETAIL "+table).first()["location"]
        if "/tables/ri/" not in p.lower() or not p.lower().rstrip("/").endswith("/"+table.split(".")[-1].lower()):
            raise RuntimeError("Ubicación de tabla inesperada para "+table)
        RI_PATHS[table]=p
    return RI_PATHS[table]

def ri_frame(c,name,rows):
    ddl=RI_SCOPE+", "+(RI_DDL.get(name) or SCHEMAS[name])
    common={k:c.get(k) for k in ["season","race_id","session_key","profile","run_id","release_id"]}
    common["ingested_at"]=ri_now()
    if name in ("DriverIdentity","DriverBridge"):
        for field in ("session_key","season","race_id"):common.pop(field)
    return spark.createDataFrame([{**r,**common} for r in rows],ddl).coalesce(1)

def ri_write(c,layer,name,rows,predicate=None,merge=None,cond=None):
    t=ri_name(layer,name)
    df=ri_frame(c,name,rows)
    if t not in RI_KNOWN:
        df.write.format("delta").mode("errorifexists").saveAsTable(t)
        RI_KNOWN.add(t)
    elif merge:
        target=DeltaTable.forPath(spark,ri_path(t))
        (target.alias("t").merge(df.alias("s"),merge)
             .whenMatchedUpdateAll(condition=cond).whenNotMatchedInsertAll().execute())
    elif predicate:
        (df.write.format("delta").mode("overwrite").option("replaceWhere",predicate).save(ri_path(t)))
    else:
        df.write.format("delta").mode("append").save(ri_path(t))
    spark.catalog.refreshTable(t)

def ri_control_rows(layer,name):
    table=ri_name(layer,name)
    return [r.asDict() for r in spark.table(table).collect()] if table in RI_KNOWN else []

def ri_lease(c,status,items=(),next_attempt=None):
    expiry=(dt.datetime.now(dt.timezone.utc)+dt.timedelta(minutes=35)).isoformat() if status=="RUNNING" else None
    lock=dict(work_key="pilot-writer",dataset="_lease",status=status,expires_at=expiry,version=ri_version(c))
    batch=[lock]+[dict(row,status=status if row["status"]=="BRONZE" else "PENDING",next_attempt=next_attempt) for row in items]
    match="t.work_key = s.work_key"
    cond=("t.expires_at IS NULL OR t.expires_at < s.ingested_at OR t.run_id=s.run_id")
    ri_write(c,"Bronze","WorkItem",batch,merge=match,cond=cond)
    if status=="RUNNING":
        held=[r for r in ri_control_rows("Bronze","WorkItem") if r["work_key"]=="pilot-writer"]
        if len(held)!=1 or held[0]["run_id"]!=c["run_id"]:raise RuntimeError("Ya hay un escritor activo")

def ri_scope(profile):
    if mode not in ("new","resume","correct","checkpoint","historical") and not (
        profile=="identities" and mode=="identities"):raise ValueError("Modo no admitido")
    if mode=="correct" and not re.fullmatch(r"[\w .-]{5,120}",reason.strip()):raise ValueError("Motivo requerido")
    if not (1<=int(max_requests)<=24 and 1<=int(max_minutes)<=20):raise ValueError("Presupuesto inválido")
    for layer,ns in RI_LAKES.items():
        for t in spark.sql("SHOW TABLES IN "+ns+".ri").collect():
            RI_KNOWN.add(ns+".ri."+t.tableName)
    releases=ri_control_rows("Gold","Release")
    active={(r["season"],r["race_id"],r["profile"]):r["release_id"] for r in releases}
    if len(active)!=len(releases):raise ValueError("Más de una versión activa")
    chosen=(int(season),int(race_id))
    if profile=="identities":
        if (*chosen,int(session_key))!=(0,0,0):raise ValueError("La identidad abarca el catálogo activo")
        return dict(season=None,race_id=None,session_key=None,profile=profile,mode=mode,run_id=str(uuid.uuid4()),
                    release_id=None,active=None,core_id=None,max_requests=int(max_requests),
                    deadline=ri_start+int(max_minutes)*60)
    if chosen==(0,0) and int(session_key)==0 and profile=="core" and mode in ("new","resume"):
        pending=ri_control_rows("Bronze","WorkItem")
        eligible=[]
        for pair,session in RI_MAP.items():
            jobs=[r for r in pending if r["session_key"]==session and r["profile"]==profile and r["dataset"]!="_lease"]
            if (*pair,profile) in active or any(r["status"]=="QUARANTINED" or (r["next_attempt"] or "")>ri_now() for r in jobs):continue
            if mode=="resume" and not jobs:continue
            eligible.append((bool(jobs),_RI_EVENTS[pair][-1],pair))
        if not eligible:return None
        chosen=max(eligible)[2]
    elif chosen not in RI_MAP or RI_MAP[chosen]!=int(session_key):raise ValueError("Fuera del mapa de carreras verificado")
    y,i=chosen
    scope=f"Season={y} AND Race_Id={i}"
    def read_ref(layer,table,columns,extra=""):
        clause=scope.lower() if layer=="Bronze" else scope
        sql=f"SELECT {columns} FROM {RI_LAKES[layer]}.dbo.{table} WHERE {clause} {extra}"
        return [r.asDict() for r in spark.sql(sql).collect()]
    b=read_ref("Bronze","All_Races","race_id","AND upper(trim(bronze))='Y'")
    d=read_ref("Gold","Dim_Races","CAST(Date AS DATE) AS local_date")
    if len(b)!=1 or len(d)!=1 or str(d[0]["local_date"])!=_RI_EVENTS[chosen][-1]:
        raise ValueError("Catálogo no conciliado")
    official=read_ref("Gold","Races_Results","Season,Race_Id,Gp_Slug,Car_Number,Driver_Name,Driver_Code,Team,Laps,Status,Position,Points")
    if not official:raise ValueError("Sin resultados oficiales")
    core_id=active.get((y,i,"core"))
    if profile!="core" and not core_id:raise ValueError("Falta la versión publicada de carrera")
    current=active.get((y,i,profile))
    selected=current
    if profile!="core" and current and any(r["release_id"]==current and r["core_id"]!=core_id for r in releases):
        if mode=="new":raise ValueError("Versión de carrera cambiada, reanudar para recalcular")
        current=None
    return dict(season=y,race_id=i,session_key=RI_MAP[chosen],profile=profile,mode=mode,run_id=str(uuid.uuid4()),
                release_id=None,active=current,selected=selected,core_id=core_id if profile!="core" else None,official=official,
                pits=read_ref("Gold","Pit_Stops","Season,Race_Id,Car_Number,Stops,Lap,Pit_Secs"+(",Time_Of_Day" if y==2026 else "")),
                max_requests=int(max_requests),deadline=ri_start+int(max_minutes)*60)

def ri_stage(c,f,model,m):
    checks=model["checks"]
    q={r["code"]:r["detail"] for r in checks if r["status"]!="PASS" or r["code"]=="lap_coverage"}
    m["quality"]=q
    c["pit_reconciliation"]=any(r["code"].startswith(("pit_reconciliation","official_pit")) for r in checks)
    c["empty_stints"]="empty_stints" in q
    pit_ref=c["pits"] if c["pit_reconciliation"] else [{k:v for k,v in row.items() if k!="Time_Of_Day"} for row in c["pits"]]
    c["release_id"]=ri_hash([ri_version(c),c["profile"],c["season"],c["race_id"],c["session_key"],c["core_id"],
        sorted((k,v.get("logical_hash")) for k,v in f.blocks.items()),
        ri_rows_hash(c["official"]),ri_rows_hash(pit_ref)])
    rel=c["release_id"]
    valid=model["publishable"] and len(checks)>0 and not any(r["status"]=="FAIL" for r in checks)
    if rel==c["active"]:
        if not valid:raise ValueError("Los controles fallaron en una versión activa")
        return "UNCHANGED"
    publish=[("Gold","SessionQuality",checks)]
    if valid:
        publish.extend((layer,name,rows) for layer in ["Silver","Gold"] for name,rows in model[layer.lower()].items())
    for layer,name,rows in publish:
        f.budget()
        ri_write(c,layer,name,rows,predicate="release_id='"+rel+"'")
        # Se relee la versión persistida y se compara cada fila, incluyendo duplicados.
        cols=[v.strip().split()[0] for v in (RI_DDL.get(name) or SCHEMAS[name]).split(",")]
        subset=lambda records:ri_rows_hash([{k:r.get(k) for k in cols} for r in records])
        saved=ri_read(layer,name,rel)
        if len(saved)!=len(rows) or subset(saved)!=subset(rows):
            raise ValueError("Fallo de verificación en "+name)
        m["counts"][name]=len(saved)
    if not valid:return "QUARANTINED"
    f.budget()
    pointer=dict(code_version=ri_version(c),core_id=c["core_id"],summary_json=ri_json(m["counts"]))
    ri_write(c,"Gold","Release",[pointer],merge="t.season=s.season AND t.race_id=s.race_id AND t.profile=s.profile")
    if len(ri_read("Gold","Release",rel))!=1:raise RuntimeError("Puntero inválido")
    return "PUBLISHED"

def ri_check_pointer(c):
    # La primera lectura del alcance precede a la reserva. No usar un puntero ya desplazado.
    table=ri_name("Gold","Release")
    if table not in RI_KNOWN:
        if any(x.tableName=="Release" for x in spark.sql("SHOW TABLES IN "+RI_LAKES["Gold"]+".ri").collect()):
            RI_KNOWN.add(table)
    if table in RI_KNOWN:
        spark.catalog.refreshTable(table)
    selected={c["profile"]:c["selected"]}
    if c["profile"]!="core":selected["core"]=c["core_id"]
    current=[r for r in ri_control_rows("Gold","Release") if
             (r["season"],r["race_id"])==(c["season"],c["race_id"])]
    for p,rel in selected.items():
        ids=[r["release_id"] for r in current if r["profile"]==p]
        if ids!=([] if rel is None else [rel]):
            raise RuntimeError("Cambió la versión de carrera durante la reserva. Revisar antes de reanudar")

def ri_main(profile,transform):
    c=ri_scope(profile)
    if not c:return ri_json({"status":"NO_CANDIDATES","requests":0})
    f=RIFetch(c)
    m={"counts":{},"quality":{},**ri_config()}
    status="FAILED"
    diag=None
    locked=False
    try:
        if c["active"] and mode in ("new","historical","checkpoint"):
            status="SKIPPED"
            c["release_id"]=c["active"]
        else:
            ri_lease(c,"RUNNING")
            locked=True
            if profile!="identities":ri_check_pointer(c)
            model=transform(c,f)
            if profile=="identities":status=ri_identity_stage(c,f,model,m)
            else:status="CHECKPOINT" if mode=="checkpoint" else ri_stage(c,f,model,m)
    except RILimit as stop:
        status="DEFERRED"
        diag=str(stop)
    except Exception as exc:
        diag=f.last_error or type(exc).__name__
        raise
    finally:
        if f.attempts:ri_write(c,"Bronze","Attempt",f.attempts)
        if locked:ri_lease(c,status,f.blocks.values(),f.next_attempt)
        run=dict(status=status,mode=mode,started_at=ri_utc,ended_at=ri_now(),elapsed_s=round(time.monotonic()-ri_start,2),
                 request_count=f.calls,cache_count=f.hits,raw_bytes=f.size,compressed_bytes=f.compressed,
                 max_minutes=int(max_minutes),max_requests=c["max_requests"],diagnostic=diag,
                 code_version=ri_version(c),metrics_json=ri_json(m),reason=reason[:120] if mode=="correct" else None)
        ri_write(c,"Bronze","LoadRun",[run])
    return ri_json(dict(run_id=c["run_id"],release_id=c["release_id"],session_key=c["session_key"],
                        **{k:v for k,v in run.items() if k!="metrics_json"},**m))

# DDL del endpoint SQL de Lake_F1_Gold
# CREATE VIEW [ri].[LapPace] AS
# -- Consultar en el endpoint de Lake_F1_Gold. Las anulaciones afectan al ritmo, nunca a la distancia.
# WITH decisions AS (
#     SELECT m.release_id, m.event_us, m.sequence_number, m.[message] AS msg,
#            CASE WHEN m.[message] LIKE '%REINSTATED%' THEN 0 ELSE 1 END AS deleted,
#            TRY_CONVERT(int,SUBSTRING(m.[message],5,CHARINDEX(' ',m.[message]+' ',5)-5)) AS car,
#            PATINDEX('% LAP [0-9]%',m.[message]) AS lap_pos, CHARINDEX(' TIME ',m.[message]) AS time_pos
#     FROM Lake_F1_Silver.ri.RaceControl AS m
#     JOIN Lake_F1_Silver.ri.[Session] AS s ON s.release_id=m.release_id
#     WHERE m.[message] LIKE 'CAR %' AND (m.[message] LIKE '% DELETED %' OR m.[message] LIKE '%REINSTATED%')
#       AND m.event_us>=s.start_us AND m.event_us<=s.end_us+CAST(7200000000 AS bigint)
# ), tokens AS (
#     SELECT release_id,event_us,sequence_number,deleted,car,
#            CASE WHEN lap_pos>0 THEN TRY_CONVERT(int,LEFT(SUBSTRING(msg,lap_pos+5,10),
#                 CHARINDEX(' ',SUBSTRING(msg,lap_pos+5,10)+' ')-1)) END AS lap,
#            CASE WHEN time_pos>0 THEN LEFT(SUBSTRING(msg,time_pos+6,14),
#                 CHARINDEX(' ',SUBSTRING(msg,time_pos+6,14)+' ')-1) END AS clock_text
#     FROM decisions
# ), parsed AS (
#     SELECT release_id,event_us,sequence_number,deleted,car,lap,
#            60000*TRY_CONVERT(int,LEFT(clock_text,NULLIF(CHARINDEX(':',clock_text),0)-1))
#              + TRY_CONVERT(int,REPLACE(RIGHT(clock_text,6),'.','')) AS ms
#     FROM tokens
# ), reinstatements AS (
#     -- Si el tiempo se repite, restituir únicamente la última anulación previa que coincida.
#     SELECT d.release_id,d.car,d.event_us,d.lap,d.ms,
#            ROW_NUMBER() OVER (PARTITION BY r.release_id,r.car,r.event_us,r.sequence_number
#                               ORDER BY d.event_us DESC,d.sequence_number DESC) AS rn
#     FROM parsed AS d JOIN parsed AS r ON d.release_id=r.release_id AND d.car=r.car
#       AND d.event_us<r.event_us AND d.deleted=1 AND r.deleted=0
#       AND (d.lap=r.lap OR (r.lap IS NULL AND d.ms=r.ms))
# ), removed AS (
#     SELECT d.release_id,d.car,d.lap,d.ms
#     FROM parsed AS d
#     WHERE d.deleted=1 AND NOT EXISTS (
#         SELECT 1 FROM reinstatements AS r WHERE r.rn=1 AND r.release_id=d.release_id AND r.car=d.car
#         AND r.event_us>=d.event_us AND (r.lap=d.lap OR (d.lap IS NULL AND r.ms=d.ms))
#     )
# )
# SELECT f.*, b.person_id, p.driver_name, p.driver_code, b.release_id AS identity_release_id
# FROM ri.LapFact AS f
# JOIN ri.[Release] AS g ON g.release_id=f.release_id AND g.[profile]='core'
# JOIN ri.DriverBridge AS b ON b.core_id=f.release_id AND b.driver_id=f.driver_id
# JOIN ri.IdentityRelease AS a ON a.release_id=b.release_id
# JOIN ri.DimDriver AS p ON p.release_id=b.release_id AND p.person_id=b.person_id
# WHERE f.is_clean=1 AND NOT EXISTS (
#     SELECT 1 FROM removed AS x WHERE x.release_id=f.release_id AND x.car=f.driver_number
#     AND (x.lap=f.lap_number OR (x.lap IS NULL AND x.ms=ROUND(f.lap_duration_s*1000,0)))
# )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
