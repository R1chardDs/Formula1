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

"""EDA retrospectiva. Solo consume versiones activas entregadas por el lector."""
import itertools
import numpy as np
import pandas as pd


def _eda_prepare(data):
    laps, entries = data["laps"].copy(), data["entries"].copy()
    key = ["session_key", "driver_number"]
    grain = key + ["lap_number"]
    for frame, columns in [(laps, grain), (entries, key)]:
        if frame[columns].isna().any().any() or frame.duplicated(columns).any():
            raise ValueError("Clave de vuelta o participación ausente o repetida")
    if not pd.MultiIndex.from_frame(laps[key]).isin(pd.MultiIndex.from_frame(entries[key])).all():
        raise ValueError("Vuelta sin participación")
    laps = laps.sort_values(grain).reset_index(drop=True)
    if not laps.lap_number.eq(laps.groupby(key).cumcount() + 1).all():
        raise ValueError("Secuencia de vueltas incompleta")
    fields = ["season", "race_id", "session_key", "local_date", "gp_slug", "driver_number",
              "driver_id", "person_id", "driver_code", "driver_name", "team", "official_laps",
              "official_status", "qualifying_position", "finish_position"]
    # Entry conserva las participaciones sin vueltas. Metadatos de carrera y no de piloto
    # se pueden completar incluso en una no salida.
    for cols, dims in [(["session_key"], ["local_date", "gp_slug"]),
                       (key, ["person_id", "qualifying_position", "finish_position"])]:
        missing = [c for c in dims if c not in entries and c in laps]
        if missing:
            entries = entries.merge(laps[cols + missing].drop_duplicates(), on=cols, how="left", validate="m:1")
    entries = entries.reindex(columns=fields).sort_values(key).reset_index(drop=True)
    for c in ["qualifying_position", "finish_position"]:
        v = pd.to_numeric(entries[c], errors="coerce").astype(float)
        entries[c] = v.where(v > 0)
    for c in ["lap_duration_s", "interval_s", "position_at_start", "start_us", "track_temperature_c",
              "air_temperature_c", "tyre_age_at_lap_start", "sector_1_s", "sector_2_s", "sector_3_s"]:
        if c not in laps:
            laps[c] = np.nan
        laps[c] = pd.to_numeric(laps[c], errors="coerce").astype(float)
    # No imputar verde, seco ni aire libre cuando faltan las señales.
    for col in ["pace_ok", "rainfall", "caution_during_lap", "neutralized_at_start",
                "is_pit_in_lap", "is_pit_out_lap"]:
        laps[col] = laps[col].astype("boolean")
    laps["pace_ok"] = laps.pace_ok.fillna(False).astype(bool)
    flags = laps.quality_flags.fillna("")
    removed = laps.is_clean.eq(True).fillna(False) & ~laps.pace_ok
    laps["valid_clock"] = (laps.lap_duration_s.gt(0) & np.isfinite(laps.lap_duration_s) &
                            laps.start_us.notna() & ~flags.str.contains("JOLPICA|LAP_DELETED") & ~removed)
    if (laps.pace_ok & (~laps.valid_clock | laps.lap_number.le(1) |
                        laps.is_pit_in_lap.fillna(False) | laps.is_pit_out_lap.fillna(False))).any():
        raise ValueError("Vuelta inadmisible en la selección de ritmo")
    active = laps.neutralized_at_start
    caution = laps.caution_during_lap
    laps["track_state"] = np.select([active.fillna(False).astype(bool), caution.fillna(False).astype(bool),
                                      (~active & ~caution).fillna(False).astype(bool)],
                                     ["NEUTRALIZED", "CAUTION", "GREEN"], default="UNKNOWN")
    laps["rain"] = np.select([laps.rainfall.fillna(False).astype(bool), (~laps.rainfall).fillna(False).astype(bool)],
                              ["RAIN", "DRY"], default="UNKNOWN")
    interval = laps.interval_s.where(laps.interval_s.ge(0) & np.isfinite(laps.interval_s))
    laps["traffic"] = np.select([laps.position_at_start.eq(1), interval.le(1), interval.le(3), interval.gt(3)],
                                 ["LEADER", "0_TO_1S", "1_TO_3S", "ABOVE_3S"], default="UNKNOWN")
    laps["run_ok"] = (laps.valid_clock & laps.lap_number.gt(1) &
                      (~laps.is_pit_in_lap & ~laps.is_pit_out_lap).fillna(False))
    laps["pace_s"] = laps.lap_duration_s.where(laps.pace_ok)
    lap_group = ["session_key", "lap_number"]
    comparison = laps.groupby(lap_group)["pace_s"]
    enough = comparison.transform("count").ge(3)
    laps["field_s"] = comparison.transform("median").where(enough)
    laps["delta_s"] = laps.pace_s - laps.field_s
    laps["delta_pct"] = 100 * laps.delta_s / laps.field_s
    for i in (1, 2, 3):
        sec = f"sector_{i}_s"
        laps[sec] = laps[sec].where(laps.pace_ok & laps[sec].gt(0))
        cohort = laps.groupby(lap_group)[sec]
        laps[f"s{i}_delta_s"] = laps[sec] - cohort.transform("median").where(cohort.transform("count").ge(3))
    by_driver = laps.groupby(key)
    laps["deviation_s"] = laps.delta_s - by_driver.delta_s.transform("median")
    laps["abs_dev_s"] = laps.deviation_s.abs()
    laps["abs_dev_pct"] = (laps.delta_pct - by_driver.delta_pct.transform("median")).abs()
    mad_s = by_driver.abs_dev_s.transform("median")
    laps["robust_z"] = (laps.deviation_s / (1.4826 * mad_s).clip(lower=0.25)).where(
        by_driver.delta_s.transform("count").ge(10))
    laps["anomaly"] = laps.robust_z.abs().ge(3.5) & laps.abs_dev_s.ge(1)
    p = -by_driver.position_at_start.diff().where(by_driver.lap_number.diff().eq(1))
    laps["places_gained"] = p.clip(lower=0)
    laps["places_lost"] = (-p).clip(lower=0)
    return laps, entries


def _eda_performance(laps, entries):
    key = ["session_key", "driver_number"]
    stats = laps.groupby(key, as_index=False).agg(
        laps=("lap_number", "size"), pace_laps=("pace_s", "count"), comparison_laps=("delta_s", "count"),
        median_s=("pace_s", "median"), best_s=("pace_s", "min"), pace_delta_s=("delta_s", "median"),
        pace_delta_pct=("delta_pct", "median"), mad_s=("abs_dev_s", "median"),
        mad_pct=("abs_dev_pct", "median"), anomalies=("anomaly", "sum"),
        s1_delta_s=("s1_delta_s", "median"), s2_delta_s=("s2_delta_s", "median"),
        s3_delta_s=("s3_delta_s", "median"), best_s1_s=("sector_1_s", "min"),
        best_s2_s=("sector_2_s", "min"), best_s3_s=("sector_3_s", "min"),
        position_pairs=("places_gained", "count"), places_gained=("places_gained", "sum"),
        places_lost=("places_lost", "sum"))
    stats["ideal_lap_s"] = stats.best_s1_s + stats.best_s2_s + stats.best_s3_s
    stats["movement_per_10"] = 10 * (stats.places_gained + stats.places_lost) / stats.position_pairs.replace(0, np.nan)
    stats.loc[stats.position_pairs.eq(0), ["places_gained", "places_lost"]] = np.nan
    # Emparejar en la misma vuelta y compuesto evita enfrentar ventanas disjuntas.
    match = ["session_key", "team", "lap_number", "compound"]
    pair = laps.loc[laps.pace_ok & laps.team.notna() & laps.compound.notna() &
                    ~laps.compound.isin(["UNKNOWN", ""]), match + ["driver_number", "pace_s"]].copy()
    peers = pair.groupby(match).pace_s
    pair = pair.assign(mate_delta_s=(2 * pair.pace_s - peers.transform("sum")).where(peers.transform("size").eq(2)))
    mate = pair.groupby(key, as_index=False).agg(teammate_laps=("mate_delta_s", "count"),
                                                  teammate_delta_s=("mate_delta_s", "median"))
    drivers = entries.merge(stats, how="left", on=key, validate="1:1").merge(mate, how="left", on=key, validate="1:1")
    for col in ["laps", "pace_laps", "comparison_laps", "anomalies", "teammate_laps", "position_pairs"]:
        drivers[col] = drivers[col].fillna(0).astype("int64")
    if (drivers.official_laps.notna() & drivers.laps.ne(drivers.official_laps)).any():
        raise ValueError("Distancia distinta a Entry")
    drivers["quali_to_finish"] = drivers.qualifying_position - drivers.finish_position
    team_key = ["season", "race_id", "session_key", "gp_slug", "team"]
    teams = drivers.groupby(team_key, as_index=False, dropna=False).agg(
        entries=("driver_number", "size"), measured_drivers=("pace_delta_pct", "count"),
        pace_laps=("pace_laps", "sum"), pace_delta_pct=("pace_delta_pct", "mean"),
        mad_pct=("mad_pct", "mean"), qual_finish_pairs=("quali_to_finish", "count"),
        mean_quali_to_finish=("quali_to_finish", "mean"), mean_movement_per_10=("movement_per_10", "mean"),
        s1_delta_s=("s1_delta_s", "mean"), s2_delta_s=("s2_delta_s", "mean"), s3_delta_s=("s3_delta_s", "mean"))
    return drivers, teams


def _eda_profiles(drivers):
    # Una participación pesa una vez. Una carrera corta no define el perfil de un piloto.
    frame = drivers.loc[drivers.person_id.notna()].copy()
    vector = ["pace_delta_pct", "mad_pct", "movement_per_10"]
    frame.loc[frame.comparison_laps.lt(10), vector] = np.nan
    profiles = frame.groupby(["season", "person_id"], as_index=False).agg(
        driver_code=("driver_code", "first"), entries=("session_key", "size"),
        measured_gps=("pace_delta_pct", "count"), pace_delta_pct=("pace_delta_pct", "median"),
        mad_pct=("mad_pct", "median"), movement_per_10=("movement_per_10", "median"),
        median_quali_to_finish=("quali_to_finish", "median"), median_teammate_delta_s=("teammate_delta_s", "median"))
    profiles["cluster_id"] = np.nan
    profiles["medoid_id"] = pd.Series(index=profiles.index, dtype="object")
    profiles["silhouette"] = np.nan
    eligible = profiles.measured_gps.ge(5) & profiles[vector].notna().all(axis=1)
    for _, g in profiles.loc[eligible].groupby("season"):
        if len(g) < 12:
            continue
        x = g[vector].to_numpy(dtype=float)
        spread = np.ptp(np.percentile(x, [25, 75], axis=0), axis=0)
        x = (x - np.median(x, axis=0)) / np.where(spread > 0, spread, 1.0)
        distance = np.abs(x[:, None, :] - x[None, :, :]).sum(axis=2)
        # Tres medoides reales por búsqueda exacta, sin semilla ni dependencia de sklearn.
        best = np.inf
        for centers in itertools.combinations(range(len(g)), 3):
            d = distance[:, centers]
            label = d.argmin(axis=1)
            cost = d.min(axis=1).sum()
            if cost < best and np.bincount(label, minlength=3).min() >= 3:
                best, groups, ids = cost, label, np.array(centers)
        if not np.isfinite(best):
            continue
        order = x[ids, 0].argsort(kind="stable").argsort()
        profiles.loc[g.index, "cluster_id"] = 1 + order[groups]
        profiles.loc[g.index, "medoid_id"] = g.person_id.to_numpy()[ids[groups]]
        for i, group in enumerate(groups):
            a = distance[i, groups == group].sum() / ((groups == group).sum() - 1)
            b = min(distance[i, groups == j].mean() for j in range(3) if j != group)
            profiles.loc[g.index[i], "silhouette"] = (b - a) / max(a, b, 1e-12)
    return profiles


def _eda_slope(age, seconds):
    ok = np.isfinite(age) & np.isfinite(seconds)
    x, y = age[ok], seconds[ok]
    if len(x) < 6 or np.ptp(x) < 5:
        return np.nan
    i, j = np.triu_indices(len(x), k=1)
    dx = x[j] - x[i]
    return np.median((y[j] - y[i])[dx != 0] / dx[dx != 0])


def _eda_tyres(laps):
    grain = ["season", "race_id", "session_key", "gp_slug", "driver_number", "person_id",
             "driver_code", "team", "stint_number", "compound", "rain"]
    t = laps.loc[laps.pace_ok & laps.tyre_age_at_lap_start.ge(0) & laps.compound.notna() &
                 ~laps.compound.isin(["UNKNOWN", ""])].copy()
    rows = []
    for key, g in t.groupby(grain, dropna=False, sort=False):
        age = g.tyre_age_at_lap_start.to_numpy(dtype=float)
        raw, adjusted = g.pace_s.to_numpy(dtype=float), g.delta_s.to_numpy(dtype=float)
        rows.append((*key, len(g), np.isfinite(adjusted).sum(), age.min(), age.max(),
                     _eda_slope(age, raw), _eda_slope(age, adjusted)))
    slopes = pd.DataFrame(rows, columns=grain + ["pace_laps", "comparison_laps", "age_min", "age_max",
                                                  "raw_s_per_lap", "relative_s_per_lap"])
    t["age_from"] = (t.tyre_age_at_lap_start // 5 * 5).astype("int64")
    groups = ["season", "race_id", "session_key", "gp_slug", "compound", "rain", "age_from"]
    bins = t.groupby(groups, as_index=False).agg(eligible=("pace_s", "count"), comparison_laps=("delta_s", "count"),
                drivers=("driver_number", "nunique"), median_s=("pace_s", "median"),
                median_delta_s=("delta_s", "median"), median_delta_pct=("delta_pct", "median"))
    bins["age_to"] = bins.age_from + 4
    return slopes, bins


def _eda_context(laps):
    frame = laps.copy()
    frame["run_s"] = frame.lap_duration_s.where(frame.run_ok)
    frame["vs_own_s"] = frame.run_s - frame.groupby(["session_key", "driver_number"]).pace_s.transform("median")
    for col, label in [("track_temperature_c", "track_c"), ("air_temperature_c", "air_c")]:
        lo = (frame[col] // 5 * 5).astype("Int64")
        frame[label] = (lo.astype("string") + "_TO_LT_" + (lo + 5).astype("string")).fillna("UNKNOWN")
    suspect = frame.track_temperature_c.eq(0) & frame.air_temperature_c.gt(10)
    if "track_review" in frame:
        suspect |= frame.track_review.fillna(False)
    frame.loc[suspect, "track_c"] = "ZERO_REVIEW"
    records = []
    key = ["season", "race_id", "session_key", "gp_slug"]
    for variable in ["track_state", "rain", "track_c", "air_c", "traffic"]:
        grouped = frame.groupby(key + [variable], as_index=False).agg(
            laps=("lap_number", "size"), drivers=("driver_number", "nunique"), running_laps=("run_s", "count"),
            median_running_s=("run_s", "median"), vs_own_laps=("vs_own_s", "count"), vs_own_s=("vs_own_s", "median"),
            pace_laps=("pace_s", "count"), median_pace_s=("pace_s", "median"),
            comparison_laps=("delta_s", "count"), median_delta_s=("delta_s", "median"))
        records.append(grouped.rename(columns={variable: "band"}).assign(dimension=variable))
    return pd.concat(records, ignore_index=True)


def _eda_pit_estimate(by_car, number, lap):
    own = by_car[number]
    a, b = own.get(lap), own.get(lap + 1)
    if not a or not b or not a.valid_clock or not b.valid_clock:
        return "MISSING_WINDOW", 0, np.nan, np.nan, np.nan
    if not a.pit_in or not b.pit_out or a.pit_out or b.pit_in:
        return "NON_ISOLATED", 0, np.nan, np.nan, np.nan
    if "UNKNOWN" in (a.track_state, b.track_state, a.rain, b.rain):
        return "UNKNOWN_STATE", 0, np.nan, np.nan, np.nan
    if a.rain != b.rain:
        return "RAIN_CHANGE", 0, np.nan, np.nan, np.nan
    pre, post = [], []
    for window, anchor, sample in [(range(lap - 4, lap), a, pre), (range(lap + 2, lap + 6), b, post)]:
        for k in window:
            v = own.get(k)
            if v and v.pace_ok and v.stint_number == anchor.stint_number and v.rain == anchor.rain:
                sample.append(k)
    if min(len(pre), len(post)) < 2:
        return "NO_LOCAL_BASELINE", 0, np.nan, np.nan, np.nan

    # Para cada rival estimar su diferencia habitual frente al piloto a ambos lados.
    def offset(rival, window):
        times = [own[k].lap_duration_s - rival[k].lap_duration_s for k in window
                 if k in rival and rival[k].pace_ok and rival[k].rain == a.rain]
        return np.median(times) if len(times) >= 2 else np.nan

    def comparable(v, anchor):
        return (v and v.run_ok and (v.pace_ok or v.track_state != "GREEN") and v.rain == anchor.rain
                and v.track_state == anchor.track_state and abs(v.start_us - anchor.start_us) <= 45e6)

    costs = []
    for other, rival in by_car.items():
        x, y = rival.get(lap), rival.get(lap + 1)
        if number == other or not comparable(x, a) or not comparable(y, b):
            continue
        expected = x.lap_duration_s + y.lap_duration_s + offset(rival, pre) + offset(rival, post)
        if np.isfinite(expected):
            costs.append(a.lap_duration_s + b.lap_duration_s - expected)
    if len(costs) < 3:
        return "FEW_CONTROLS", len(costs), np.nan, np.nan, np.nan
    return "ESTIMATED", len(costs), *np.percentile(costs, [25, 50, 75])


def _eda_duel(by_car, early, late):
    # El primer cruce común es el inicio de la entrada temprana. El último, tras
    # completar la vuelta de salida del piloto que paró más tarde.
    first, last = early.lap_number, late.lap_number + 2
    if early.driver_number == late.driver_number or not 1 <= late.lap_number - first <= 3:
        return None
    a, b = by_car[early.driver_number], by_car[late.driver_number]
    if any(k not in t or not np.isfinite(t[k].start_us) for t in (a, b) for k in (first, last)):
        return None
    before = (a[first].start_us - b[first].start_us) / 1e6
    after = (a[last].start_us - b[last].start_us) / 1e6
    if not 0 < abs(before) <= 3 or not after:
        return None
    for t, stop in [(a, first), (b, late.lap_number)]:
        for k in range(first, last):
            v = t.get(k)
            if not v or not v.valid_clock or v.track_state != "GREEN" or v.rain != a[first].rain:
                return None
            if v.pit_in != (k == stop) or v.pit_out != (k == stop + 1):
                return None
            if k not in (stop, stop + 1) and not v.pace_ok:
                return None
    if a[first].rain == "UNKNOWN":
        return None
    switch = before * after < 0
    label = ("UNDERCUT" if before > 0 else "OVERCUT") if switch else "ORDER_HELD"
    return (early.driver_number, late.driver_number, a[first].driver_code, b[first].driver_code, first,
            late.lap_number, last, a[first].team == b[first].team, before, after, before - after,
            "EARLY_BEHIND" if before > 0 else "EARLY_AHEAD", label)


def _eda_pits(laps, pits):
    scope = ["season", "race_id", "session_key", "gp_slug"]
    stop_cols = scope + ["driver_number", "person_id", "driver_code", "team", "stop_number", "lap_number",
                         "from_compound", "to_compound", "track_state", "rain", "official_pit_s", "stop_duration_s",
                         "in_out_s", "places_net", "status", "controls", "q25_s", "net_loss_s", "q75_s"]
    duel_cols = scope + ["early_number", "late_number", "early_code", "late_code", "early_lap", "late_lap",
                         "observed_at_lap", "same_team", "early_gap_before_s", "early_gap_after_s",
                         "early_gain_s", "initial_order", "outcome"]
    stops, duels = [], []
    if not pits.empty:
        keys = ["session_key", "driver_number"]
        if any(pits.duplicated(keys + [k]).any() for k in ("stop_number", "lap_number")):
            raise ValueError("Parada duplicada")
        if not pits.session_key.isin(laps.session_key).all():
            raise ValueError("Parada sin carrera")
        columns = ["driver_number", "person_id", "driver_code", "team", "lap_number", "start_us", "lap_duration_s",
                   "position_at_start", "run_ok", "pace_ok", "rain", "track_state", "valid_clock", "compound",
                   "stint_number"]
        slim = laps[columns + scope].assign(pit_in=laps.is_pit_in_lap.fillna(False).astype(bool),
                                           pit_out=laps.is_pit_out_lap.fillna(False).astype(bool))
        for sid, race in slim.groupby("session_key"):
            contest = tuple(race.iloc[0][scope])
            by_car = {}
            for row in race.itertuples(index=False):
                by_car.setdefault(row.driver_number, {})[row.lap_number] = row
            gp = pits.loc[pits.session_key.eq(sid)].sort_values(["lap_number", "driver_number"])
            events = list(gp.itertuples(index=False))
            for event in events:
                n, k = event.driver_number, event.lap_number
                if k not in by_car.get(n, {}):
                    raise ValueError("Parada sin vuelta de entrada")
                a, b, c = [by_car[n].get(k + offset) for offset in (0, 1, 2)]
                states = (a.track_state, b.track_state if b else "UNKNOWN")
                track = next(x for x in ["UNKNOWN", "NEUTRALIZED", "CAUTION", "GREEN"] if x in states)
                stops.append((*contest, n, a.person_id, a.driver_code, a.team, event.stop_number, k, a.compound,
                              b.compound if b else None, track, a.rain, event.official_pit_s, event.stop_duration_s,
                              a.lap_duration_s + b.lap_duration_s if b else np.nan,
                              a.position_at_start - c.position_at_start if c else np.nan,
                              *_eda_pit_estimate(by_car, n, k)))
            for early, late in itertools.combinations(events, 2):
                duel = _eda_duel(by_car, early, late)
                if duel is not None:
                    duels.append((*contest, *duel))
    return pd.DataFrame(stops, columns=stop_cols), pd.DataFrame(duels, columns=duel_cols)


def explore_analysis(data) -> dict[str, pd.DataFrame]:
    """Tablas descriptivas de las carreras activas. Ninguna es un predictor al corte."""
    laps, entries = _eda_prepare(data)
    drivers, teams = _eda_performance(laps, entries)
    slopes, bins = _eda_tyres(laps)
    stops, duels = _eda_pits(laps, data["pits"])
    anomaly = laps.loc[laps.anomaly, ["season", "race_id", "session_key", "gp_slug", "driver_number", "person_id",
                                      "driver_code", "lap_number", "lap_duration_s", "compound", "tyre_age_at_lap_start",
                                      "traffic", "rain", "delta_s", "deviation_s", "robust_z"]].reset_index(drop=True)
    return {"DriverPerformance": drivers, "TeamPerformance": teams, "TyreDegradation": slopes,
            "TyreAge": bins, "PitLoss": stops, "PitDuel": duels, "ContextPace": _eda_context(laps),
            "DriverProfile": _eda_profiles(drivers), "PaceAnomaly": anomaly}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Predicción de la vuelta n+1 al conocerse n. Funciona en Python y como celda de Fabric."""
import bisect
import collections
import contextlib
import hashlib
import json
import math
import re
import time

import numpy as np
import pandas as pd


_ML_SPEC = "ri-next-1.0"
_ML_SEED = 2718
_ML_CAL, _ML_TEST = "2026-08-01", "2026-10-01"
_ML_KEY = ["session_key", "driver_number", "lap_number"]
_ML_IDS = ["season", "race_id", "session_key", "driver_number", "driver_id", "person_id",
           "driver_code", "gp_slug", "local_date", "lap_number"]
_ML_CUT = _ML_IDS + ["target_lap", "cutoff_us", "cutoff_utc"]
_ML_CAT = ["gp_slug", "person_id", "team", "compound", "track_state"]
_ML_NUM = ["lap_number", "stint_number", "tyre_age_at_lap_start", "qualifying_position",
           "position_at_cut", "position_age_s", "interval_at_start_s", "gap_at_start_s",
           "interval_age_at_start_s", "air_temperature_c", "track_temperature_c", "weather_age_s",
           "median3_s", "last_minus_median_s", "trend_s", "spread_s", "s1_share", "s2_share"]
_ML_PARAMS = {
    "ridge": {"alpha": 100., "solver": "cholesky"},
    "boosting": {"loss": "absolute_error", "learning_rate": .06, "max_iter": 80,
                 "max_leaf_nodes": 12, "min_samples_leaf": 65, "l2_regularization": 1.,
                 "early_stopping": False, "random_state": _ML_SEED},
}


def _ml_us(values):
    """Enteros de microsegundos UTC, sin depender de la resolución por defecto de pandas."""
    t = pd.to_datetime(values, utc=True, format="ISO8601", errors="raise")
    return pd.Series(t.to_numpy(dtype="datetime64[us]").view("int64"), index=values.index,
                     dtype="Int64").mask(t.isna())


def _ml_events(frame):
    # El evento debe haber ocurrido y haberse revelado. No imputar disponibilidades ausentes.
    if frame.empty:
        return []
    f = frame.loc[frame.available_at.notna()].copy()
    f["known_us"] = np.maximum(_ml_us(f.available_at), f.event_us.astype("Int64"))
    order = [k for k in ("known_us", "event_us", "sequence_number", "message") if k in f]
    return f.sort_values(order, kind="stable").itertuples(index=False)


def _ml_timeline(data):
    # Un índice separado por sesión impide heredar observaciones de otro GP.
    weather, positions = {}, {}
    for name, table in (("weather", weather), ("positions", positions)):
        for r in _ml_events(data[name]):
            key = r.session_key if name == "weather" else (r.session_key, r.driver_number)
            dates, rows = table.setdefault(key, ([], []))
            dates.append(r.known_us)
            rows.append(r)
    pits = {}
    for r in _ml_events(data["pits"]):
        pits.setdefault((r.session_key, r.driver_number, r.lap_number), r.known_us)
    states, sanctions, active = {}, collections.defaultdict(list), collections.defaultdict(set)
    for r in _ml_events(data["control"]):
        sid = r.session_key
        msg, flag, scope = str(r.message).upper(), str(r.flag).upper(), str(r.scope).upper()
        track = active[sid]
        if "SAFETY CAR DEPLOYED" in msg or msg == "VSC DEPLOYED" or flag == "RED":
            track.add("stop")
        if "YELLOW" in flag:
            track.add(("yellow", r.sector if pd.notna(r.sector) else None))
        if flag in ("CLEAR", "GREEN"):
            if scope == "TRACK":
                track.clear()
            elif scope == "SECTOR":
                track.discard(("yellow", r.sector))
        if msg == "CHEQUERED FLAG" or flag == "CHEQUERED":
            track.add("finish")
        dates, rows = states.setdefault(sid, ([], []))
        dates.append(r.known_us)
        rows.append("FINISH" if "finish" in track else "CAUTION" if track else "GREEN")
        car = re.match(r"CAR (\d+)\b", msg)
        if car and ("DELETED" in msg or "REINSTATED" in msg) and r.elapsed_us >= 0:
            lap = re.search(r"\bLAP (\d+)\b", msg)
            clock = re.search(r"\bTIME (\d+):(\d{2})\.(\d{3})\b", msg)
            ms = int(clock[1])*60000 + int(clock[2])*1000 + int(clock[3]) if clock else None
            sanctions[(sid, int(car[1]))].append(
                (r.known_us, int(lap[1]) if lap else None, ms, "REINSTATED" in msg))
    return weather, positions, pits, states, sanctions


def _ml_asof(index, key, cut):
    dates, rows = index.get(key, ([], []))
    i = bisect.bisect_right(dates, cut) - 1
    return rows[i] if i >= 0 else None


def _ml_driver_features(rows, timeline):
    weather, positions, pits, states, sanctions = timeline
    history = collections.defaultdict(list)
    # Revisar anulaciones conforme llegan. Una decisión posterior nunca reescribe un corte.
    removed, clock_laps, cursor, prior = {}, {}, 0, -1
    for r in rows.itertuples(index=False):
        sid, n, lap = r.session_key, r.driver_number, r.lap_number
        key = (sid, n)
        cut = int(r.cutoff_us) if pd.notna(r.cutoff_us) else None
        reason = None
        if sid == 10033:
            reason = "REBUILT_STINTS"
        elif cut is None or pd.isna(r.start_us) or pd.isna(r.lap_duration_s):
            reason = "NO_CLOCK"
        if reason:
            yield {"abstain_reason": reason, "track_state": "UNKNOWN", "known_clean_laps": 0}
            continue
        if cut <= prior or cut < r.start_us + round(r.lap_duration_s * 1e6):
            raise ValueError("Reloj de vuelta inválido o fuera de orden")
        prior = cut
        clock_laps[round(r.lap_duration_s*1000)] = lap
        events = sanctions[key]
        while cursor < len(events) and events[cursor][0] <= cut:
            _, affected, ms, restored = events[cursor]
            cursor += 1
            if restored:
                if affected is None and ms is not None:
                    affected = next((k for k in reversed(removed) if removed[k] == ms), None)
                removed.pop(affected, None)
            else:
                affected = affected if affected is not None else clock_laps.get(ms)
                if affected is not None:
                    removed[affected] = ms
        dates, status = states.get(sid, ([], []))
        lo, hi = bisect.bisect_right(dates, r.start_us)-1, bisect.bisect_right(dates, cut)
        track = status[hi-1] if hi else "UNKNOWN"
        pos, w = _ml_asof(positions, key, cut), _ml_asof(weather, sid, cut)
        w_age = (cut-w.event_us)/1e6 if w else np.nan
        if w_age > 120:
            w = None
        if track == "GREEN":
            track = "UNKNOWN_WEATHER" if w is None or pd.isna(w.rainfall) else "WET" if w.rainfall else "DRY"
        suspicious = bool(w and pd.notna(w.track_temperature_c) and w.track_temperature_c == 0
                          and pd.notna(w.air_temperature_c) and w.air_temperature_c > 10)
        context = dict(track_state=track, position_at_cut=pos.position_number if pos else np.nan,
                       position_age_s=(cut-pos.event_us)/1e6 if pos else np.nan,
                       weather_age_s=w_age, air_temperature_c=w.air_temperature_c if w else np.nan,
                       track_temperature_suspect=suspicious,
                       track_temperature_c=w.track_temperature_c if w and not suspicious else np.nan)
        if track == "FINISH":
            reason = "FINISH"
        elif lap == 1:
            reason = "START"
        elif lo < 0 or any(s != "GREEN" for s in status[lo:hi]):
            reason = "TRACK_CONTROL"
        elif pd.isna(r.is_pit_out_lap) or r.is_pit_out_lap or pits.get((*key, lap), math.inf) <= cut:
            reason = "PIT"
        elif any(pd.isna(x) or x <= 0 for x in (r.sector_1_s, r.sector_2_s, r.sector_3_s, r.lap_duration_s)):
            reason = "INCOMPLETE"
        elif abs(r.sector_1_s + r.sector_2_s + r.sector_3_s - r.lap_duration_s) > .001001:
            reason = "SECTOR_MISMATCH"
        stint = history[r.stint_number, r.compound]
        if not reason:
            stint.append((lap, r.lap_duration_s))
        valid = [(i, t) for i, t in stint if i not in removed and pits.get((*key, i), math.inf) > cut]
        context["known_clean_laps"] = len(valid)
        if not reason and lap in removed:
            reason = "DELETED"
        if not reason and len(valid) < 3:
            reason = "HISTORY_LT3"
        if not reason:
            (a, x), (b, y), (c, z) = valid[-3:]
            mn, med, mx = sorted((x, y, z))
            context.update(history_lap_1=a, history_lap_2=b, history_lap_3=c,
                           history_s_1=x, history_s_2=y, history_s_3=z,
                           median3_s=med, last_minus_median_s=z-med,
                           trend_s=(z-x)/(c-a), spread_s=mx-mn,
                           s1_share=r.sector_1_s/z, s2_share=r.sector_2_s/z)
        yield dict(context, abstain_reason=reason or "OK")


def _ml_features(data):
    """Usa una lista explícita de campos observables. No lee etiquetas, clasificación final ni fin de tanda."""
    static = _ML_IDS + ["team", "stint_number", "compound", "tyre_age_at_lap_start", "qualifying_position"]
    fields = static + ["start_us", "available_at", "lap_duration_s", "sector_1_s", "sector_2_s",
                       "sector_3_s", "is_pit_out_lap", "interval_s", "gap_to_leader_s", "interval_age_s"]
    f = data["laps"][fields].sort_values(_ML_KEY).reset_index(drop=True)
    if f.empty or f.duplicated(_ML_KEY).any() or f[_ML_KEY].isna().any().any():
        raise ValueError("Se requiere una fila por sesión, dorsal y vuelta")
    f["cutoff_us"] = _ml_us(f.available_at)
    f["local_date"] = pd.to_datetime(f.local_date, errors="raise").dt.strftime("%Y-%m-%d")
    if f.local_date.isna().any() or f.groupby("session_key").local_date.nunique().max() != 1:
        raise ValueError("Una sesión debe pertenecer a una sola fecha")
    timeline = _ml_timeline(data)
    observed = [row for _, g in f.groupby(["session_key", "driver_number"], sort=False)
                for row in _ml_driver_features(g, timeline)]
    extras = ["position_at_cut", "position_age_s", "weather_age_s", "air_temperature_c", "track_temperature_c",
              "history_lap_1", "history_lap_2", "history_lap_3", "history_s_1", "history_s_2", "history_s_3",
              "median3_s", "last_minus_median_s", "trend_s", "spread_s", "s1_share", "s2_share"]
    x = pd.DataFrame(observed, columns=["abstain_reason", "track_state", "known_clean_laps",
                                       "track_temperature_suspect"] + extras)
    x["track_temperature_suspect"] = x.track_temperature_suspect.eq(True)
    x[extras] = x[extras].astype("float64")
    out = f[static].assign(target_lap=f.lap_number+1, cutoff_us=f.cutoff_us, cutoff_utc=f.available_at,
                           interval_at_start_s=f.interval_s, gap_at_start_s=f.gap_to_leader_s,
                           interval_age_at_start_s=f.interval_age_s)
    out = pd.concat([out, x], axis=1)
    out["issued"] = out.abstain_reason.eq("OK")
    out["split"] = np.where(f.local_date < _ML_CAL, "train",
                            np.where(f.local_date < _ML_TEST, "calibration", "test"))
    return out


def _ml_labels(laps, features):
    # Unión exacta con n+1, sin saltar una vuelta ausente para encontrar una etiqueta conveniente.
    future = laps[_ML_KEY + ["lap_duration_s", "pace_ok", "stint_number", "is_pit_in_lap",
                             "is_pit_out_lap", "available_at"]].copy()
    future["lap_number"] -= 1
    future = features[_ML_KEY].merge(future, on=_ML_KEY, how="left", validate="1:1", indicator=True)
    later = _ml_us(future.available_at).gt(features.cutoff_us).fillna(False)
    valid = [~features.issued, future._merge.ne("both"), future.is_pit_in_lap.eq(True),
             future.is_pit_out_lap.eq(True), future.stint_number.ne(features.stint_number),
             ~future.pace_ok.eq(True), ~later, ~future.lap_duration_s.gt(0)]
    reasons = ["NOT_ISSUED", "NO_NEXT_LAP", "PIT_IN", "PIT_OUT", "NEW_STINT",
               "NOT_PACE", "NO_NEXT_CLOCK", "NO_NEXT_TIME"]
    why = np.select([v.fillna(False).to_numpy(dtype=bool) for v in valid], reasons, default="OK")
    return pd.DataFrame({"actual_s": future.lap_duration_s, "evaluable": why == "OK", "evaluation_reason": why})


def _ml_inputs(features):
    x = features[_ML_NUM].astype("float64").replace([np.inf, -np.inf], np.nan)
    for key in _ML_CAT:
        x[key] = features[key].fillna("UNKNOWN").astype(str)
    return x


def _ml_pipeline(name):
    from sklearn.compose import ColumnTransformer
    from sklearn.ensemble import HistGradientBoostingRegressor
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import Ridge
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler

    numbers = make_pipeline(SimpleImputer(strategy="median", add_indicator=True, keep_empty_features=True),
                            StandardScaler())
    prep = ColumnTransformer([("num", numbers, _ML_NUM),
                              ("cat", OneHotEncoder(handle_unknown="ignore"), _ML_CAT)], sparse_threshold=0)
    cls = Ridge if name == "ridge" else HistGradientBoostingRegressor
    return make_pipeline(prep, cls(**_ML_PARAMS[name]))


def _ml_digest(frame):
    content = frame.to_csv(index=False, float_format="%.15g", lineterminator="\n")
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def _ml_radius(residuals):
    """Cuantil finito de residuos absolutos de carreras de calibración, sin consultar prueba."""
    a = np.abs(np.asarray(residuals, dtype=float))
    k = math.ceil(.90 * (len(a)+1))
    if not len(a) or k > len(a) or not np.isfinite(a).all():
        raise ValueError("Calibración insuficiente o residual no finito")
    return float(np.partition(a, k-1)[k-1])


def train_predict_models(features, labels):
    """Ajusta los dos estimadores del residual y los radios de los tres métodos solo con historia."""
    import sklearn
    from threadpoolctl import threadpool_limits

    train = features.split.eq("train") & labels.evaluable
    cal = features.split.eq("calibration") & labels.evaluable
    if not train.any() or not cal.any():
        raise ValueError("Se necesitan carreras previas de ajuste y calibración")
    if (features.loc[train, "local_date"].max() >= _ML_CAL
            or features.loc[cal, "local_date"].min() < _ML_CAL
            or features.loc[cal, "local_date"].max() >= _ML_TEST):
        raise ValueError("Partición temporal inválida")
    before = train | cal
    x = _ml_inputs(features.loc[before])
    target = labels.loc[before, "actual_s"] - x.median3_s
    signature = features.loc[before, _ML_KEY + ["local_date", "cutoff_us", "split"]].join(
        x.drop(columns="lap_number")).assign(actual_s=labels.actual_s)
    manifest = dict(spec=_ML_SPEC, sklearn=sklearn.__version__, parameters=_ML_PARAMS, seed=_ML_SEED,
                    inputs=_ML_NUM+_ML_CAT, feature_hash=_ml_digest(signature),
                    train_rows=int(train.sum()), calibration_rows=int(cal.sum()),
                    train_sessions=sorted(map(int, features.loc[train, "session_key"].unique())),
                    calibration_sessions=sorted(map(int, features.loc[cal, "session_key"].unique())),
                    cal_from=_ML_CAL, test_from=_ML_TEST, target="next_clean_s_minus_median3_s")
    digest = hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()
    result = {"versions": {}, "radius": {}, "models": {}, "manifest": manifest}
    itr, ical = features.index[train], features.index[cal]
    with threadpool_limits(limits=1):
        for name in ("median3", "ridge", "boosting"):
            z = target.loc[ical].to_numpy()
            if name != "median3":
                model = _ml_pipeline(name)
                model.fit(x.loc[itr], target.loc[itr])
                result["models"][name] = model
                z = z - model.predict(x.loc[ical])
            result["radius"][name] = _ml_radius(z)
            result["versions"][name] = f"{_ML_SPEC}-{name}-{digest[:16]}"
    return result


def _ml_forecasts(features, labels, trained):
    from threadpoolctl import threadpool_limits

    results, latency = [], {}
    for name in ("median3", *trained["models"]):
        scope = features.index if name == "median3" else features.index[features.split.eq("test")]
        f = features.loc[scope]
        p = f[_ML_CUT].copy()
        p["model_name"] = name
        p["model_version"] = _ML_SPEC + "-median3"
        p[["split", "issued", "abstain_reason"]] = f[["split", "issued", "abstain_reason"]]
        p["prediction_s"] = f.median3_s
        p["lower_90_s"], p["upper_90_s"] = np.nan, np.nan
        test = f.split.eq("test")
        if trained["versions"] and test.any():
            p.loc[test, "model_version"] = trained["versions"][name]
            take = f.index[test & f.issued]
            if len(take):
                if name != "median3":
                    x = _ml_inputs(f.loc[take])
                    with threadpool_limits(limits=1):
                        t0 = time.perf_counter()
                        residual = trained["models"][name].predict(x)
                        latency[name] = 1e6 * (time.perf_counter()-t0) / len(take)
                    p.loc[take, "prediction_s"] += residual
                width = trained["radius"][name]
                p.loc[take, "lower_90_s"] = p.loc[take, "prediction_s"] - width
                p.loc[take, "upper_90_s"] = p.loc[take, "prediction_s"] + width
        if not np.isfinite(p.loc[p.issued, "prediction_s"]).all() or (p.loc[p.issued, "prediction_s"] <= 0).any():
            raise ValueError("Una predicción emitida tiene tiempo inválido")
        # Las etiquetas no se incorporan hasta que se han fijado las predicciones.
        p = p.join(labels)
        p["error_s"] = (p.prediction_s - p.actual_s).where(p.evaluable)
        p["abs_error_s"] = p.error_s.abs()
        results.append(p)
    return pd.concat(results, ignore_index=True), latency


def _ml_metrics(features, predictions):
    frame = predictions.merge(features[_ML_KEY+["compound", "track_state", "median3_s"]],
                              on=_ML_KEY, how="left", validate="m:1")
    frame["base_abs"] = (frame.median3_s-frame.actual_s).abs().where(frame.evaluable)
    frame["squared"] = frame.error_s.pow(2)
    with_band = frame.evaluable & frame.lower_90_s.notna()
    frame["covered"] = frame.actual_s.between(frame.lower_90_s, frame.upper_90_s).astype(float).where(with_band)
    frame["width"] = (frame.upper_90_s - frame.lower_90_s).where(with_band)
    dimensions = {"all": None, "season": "season", "race": "session_key", "driver": "person_id",
                  "circuit": "gp_slug", "compound": "compound", "condition": "track_state"}
    groups = []
    for name, field in dimensions.items():
        frame["group_value"] = "all" if field is None else frame[field].fillna("UNKNOWN").astype(str)
        by = ["model_name", "model_version", "split", "group_value"]
        result = frame.groupby(by, sort=True, as_index=False).agg(
            n_cuts=("session_key", "size"), n_sessions=("session_key", "nunique"),
            n_issued=("issued", "sum"), n_evaluable=("evaluable", "sum"), n_intervals=("covered", "count"),
            mae_s=("abs_error_s", "mean"), mse=("squared", "mean"), bias_s=("error_s", "mean"),
            interval_coverage_90=("covered", "mean"), interval_width_s=("width", "mean"),
            baseline_mae_s=("base_abs", "mean"))
        result["group_type"] = name
        groups.append(result)
    out = pd.concat(groups, ignore_index=True)
    out["rmse_s"] = np.sqrt(out.pop("mse"))
    out["mae_gain_s"] = out.baseline_mae_s - out.mae_s
    out["mae_gain_pct"] = out.mae_gain_s * 100 / out.baseline_mae_s.where(out.baseline_mae_s > 0)
    out["issue_rate"] = out.n_issued / out.n_cuts
    out["evaluation_rate"] = out.n_evaluable / out.n_issued.where(out.n_issued > 0)
    return out


def _ml_experiment():
    # No cambia el experimento global ni la configuración de autologging de otros notebooks.
    import mlflow
    name = "RI_Prediccion"
    exp = mlflow.get_experiment_by_name(name)
    identifier = exp.experiment_id if exp else mlflow.create_experiment(name)
    return mlflow.start_run(experiment_id=identifier, run_name=_ML_SPEC, nested=mlflow.active_run() is not None)


def _ml_log(trained, features, predictions, metrics, latency):
    import inspect
    import mlflow
    import mlflow.sklearn
    from mlflow.models import infer_signature

    manifest = trained["manifest"]
    mlflow.log_params({k: manifest[k] for k in ("spec", "sklearn", "seed", "feature_hash", "train_rows",
                                              "calibration_rows", "cal_from", "test_from", "target")})
    mlflow.log_dict(dict(manifest, versions=trained["versions"], radius_s=trained["radius"],
                         test_sessions=sorted(map(int, features.loc[features.split.eq("test"), "session_key"].unique())),
                         predictions_sha256=_ml_digest(predictions)), "manifest.json")
    for row in metrics.loc[metrics.split.eq("test") & metrics.group_type.eq("all")].itertuples():
        mlflow.log_metrics({row.model_name+"_"+k: float(v) for k,v in row._asdict().items()
                            if isinstance(v, (float, int)) and k != "Index" and np.isfinite(v)})
    mlflow.log_metrics({name+"_batch_us_per_row": value for name, value in latency.items()})
    example = _ml_inputs(features.loc[features.split.eq("train") & features.issued].head(8))
    for name, model in trained["models"].items():
        prefix = "name" if "name" in inspect.signature(mlflow.sklearn.log_model).parameters else "artifact_path"
        mlflow.sklearn.log_model(model, **{prefix: name + "_residual"},
                                 signature=infer_signature(example, model.predict(example)))


def predict_analysis(data, tracking=False):
    """Sin red por defecto. En Fabric, tracking=True registra la comparación y ambos modelos."""
    features = _ml_features(data)
    labels = _ml_labels(data["laps"], features)
    available = {"train", "calibration", "test"} <= set(features.split)
    if tracking and not available:
        raise ValueError("No registrar modelos sin las tres particiones cronológicas")
    with _ml_experiment() if tracking else contextlib.nullcontext():
        trained = train_predict_models(features, labels) if available else {"models": {}, "versions": {}}
        predictions, latency = _ml_forecasts(features, labels, trained)
        metrics = _ml_metrics(features, predictions)
        if tracking:
            _ml_log(trained, features, predictions, metrics, latency)
    return dict(RaceFeatures=features, LapPredictions=predictions, ModelMetrics=metrics)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Decisión en Suzuka al cierre de V18. Simulación y validación condicional separadas."""

import numpy as np
import pandas as pd


# Distancias programadas antes de cada carrera. Nunca usar max(lap_number) como horizonte.
# Sesión -> año, carrera, distancia, pérdida neta de referencia (supuesto en segundos).
_STRAT_EVENTS = {
    10006: (2025, 1256, 53, 22.), 10033: (2025, 1259, 57, 21.),
    11253: (2026, 1281, 53, 22.), 11280: (2026, 1284, 57, 21.),
    11361: (2026, 1293, 53, 24.), 11396: (2026, 1297, 56, 21.),
    11420: (2026, 1300, 50, 22.),
}
_STRAT_SEED = 51863
_STRAT_DRAWS = 2048
_STRAT_TARGET = 63
_STRAT_RIVAL = 16
_STRAT_CUT = 18
_STRAT_REFERENCE = ((21, "HARD"),)
_STRAT_SCENARIOS = ("base", "cover", "rival_late", "degradation", "traffic", "vsc")
# Diferencia en goma fresca y deriva por vuelta de edad. Sensibilidad explícita, no desgaste físico.
_STRAT_TYRES = {"HARD": (0.42, .022), "MEDIUM": (0., .043), "SOFT": (-.48, .115)}
_STRAT_FUEL = -.055


def _strat_us(series):
    ts = pd.to_datetime(series, utc=True, errors="coerce", format="mixed")
    return ts.dt.tz_localize(None).to_numpy(dtype="datetime64[us]").astype("int64")


def _strat_label(plan):
    return "-".join(f"{lap}{compound[0]}" for lap, compound in plan) or "stay"


def _strat_options():
    # Candidatos y controles negativos. El cambio se realiza al final de la vuelta indicada.
    yield ()
    yield ((19, "MEDIUM"),)
    yield ((19, "SOFT"),)
    for lap in range(19, 26):
        yield ((lap, "HARD"),)
        yield ((lap, "SOFT"), (lap+8, "HARD"))
        yield ((lap, "HARD"), (44, "SOFT"))


def _strat_restriction(ctx, plan):
    """Reglas circunscritas al piloto seco de Japón 2025. El stock es un escenario."""
    target = ctx["field"][_STRAT_TARGET]
    if ctx["session_key"] != 10006 or target["used"] != {"MEDIUM"}:
        return "outside_dry_japan_2025"
    compounds = [c for _, c in plan]
    if len(set(compounds) | target["used"]) < 2:
        return "two_dry_specs_required"
    inventory = {"HARD": 1, "SOFT": 1}
    previous = _STRAT_CUT
    for stop, comp in plan:
        if stop <= previous or stop >= ctx["distance"]:
            return "stop_outside_window"
        if not inventory.get(comp):
            return "outside_assumed_stock"
        inventory[comp] -= 1
        previous = stop
    # Límites experimentales conservadores de recorrido. No son un límite reglamentario.
    for (stop, comp), (end, _) in zip(plan, plan[1:]+((ctx["distance"], ""),)):
        if end-stop > {"HARD": 38, "SOFT": 12}[comp]:
            return "outside_model_stint_limit"
    return "conditional_inventory"


def _strat_state(history, stops, calibrated=False, decision=_STRAT_CUT):
    """Solo vueltas disponibles y entradas de boxes comunicadas antes del corte."""
    last = history.iloc[-1]
    known = set(history.compound)
    if not known.issubset(_STRAT_TYRES) or pd.isna(last.tyre_age_at_lap_start):
        return None, []
    stop_laps = set(stops)
    # El cambio de tanda ya visible confirma una parada aunque el reloj de PitEvent falte.
    changed = history.stint_number.diff().fillna(0).ne(0) & history.lap_number.diff().eq(1)
    stop_laps.update(int(lap)-1 for lap in history.loc[changed, "lap_number"])
    running = history[(history.lap_number > 1) & ~history.lap_number.isin(stop_laps)
                      & ~(history.lap_number-1).isin(stop_laps)
                      & history.neutralized_at_start.eq(False) & history.rainfall.eq(False)]
    losses = []
    for stop in sorted(stop_laps):
        pair = history[history.lap_number.isin((stop, stop+1))]
        before = running.loc[running.lap_number < stop, "lap_duration_s"].tail(3)
        if (len(pair) == 2 and len(before) == 3 and pair.neutralized_at_start.eq(False).all()
                and pair.rainfall.eq(False).all()):
            excess = float(pair.lap_duration_s.sum() - 2*before.median())
            if 10 <= excess <= 40:
                losses.append(excess)
    if calibrated and decision>18:
        # Una vuelta que empezó en verde puede haber terminado bajo SC.
        # No mezclar la entrada en neutralización con el ritmo normal al actualizar.
        typical = running.lap_duration_s.median()
        running = running.loc[running.lap_duration_s.between(.90*typical, 1.10*typical)]
    recent = running.dropna(subset=["tyre_age_at_lap_start"]).tail(6)
    if len(recent) < 3:
        return None, losses
    # Trasladar el ritmo observado a la V18 y a una goma media de edad cero.
    adjusted = np.array([r.lap_duration_s - _STRAT_FUEL*(r.lap_number-decision)
                         - _STRAT_TYRES[r.compound][0] - _STRAT_TYRES[r.compound][1]*r.tyre_age_at_lap_start
                         for r in recent.itertuples()])
    if calibrated:
        scale = float(np.clip(recent.lap_duration_s.median()/95., .65, 1.35))
        fuel = _STRAT_FUEL * scale**2
        tyres = {key: (.25*base*scale, (.75*.022 + .25*slope)*scale**2)
                 for key,(base,slope) in _STRAT_TYRES.items()}
        adjusted = np.array([r.lap_duration_s - fuel*(r.lap_number-decision)
                             - tyres[r.compound][0] - tyres[r.compound][1]*r.tyre_age_at_lap_start
                             for r in recent.itertuples()])
    center = float(np.median(adjusted))
    sigma = float(np.clip(1.4826*np.median(np.abs(adjusted-center)), .25, .9))
    result = dict(lap=int(last.lap_number), cross=int(last.cross_us), pace=center, sigma=sigma,
                age=int(last.tyre_age_at_lap_start)+1, compound=last.compound, used=known,
                pending=int(last.lap_number) in stop_laps)
    if calibrated:
        result.update(tyres=tyres, fuel=fuel)
    return result, losses


def _strat_context(laps, pits, sid, *, event=None, calibrated=False, decision=_STRAT_CUT):
    year, race, distance, prior = event if event is not None else _STRAT_EVENTS[sid]
    # end_us puede haber sido recortado por el inicio de la siguiente vuelta.
    # Se usa el cruce reconstruido y se exige además disponibilidad de la vuelta.
    fields = ["driver_number", "lap_number", "available_at", "start_us", "lap_duration_s",
              "compound", "stint_number", "tyre_age_at_lap_start", "neutralized_at_start", "rainfall"]
    rows = laps.loc[(laps.session_key == sid) & (laps.season == year) & (laps.race_id == race), fields].copy()
    rows["known_us"] = _strat_us(rows.available_at)
    stamp = rows.loc[(rows.driver_number == _STRAT_TARGET) & (rows.lap_number == decision), "known_us"]
    if len(stamp) != 1 or stamp.iloc[0] <= 0:
        return None, "missing_decision_clock"
    cut = int(stamp.iloc[0])
    visible = rows.loc[rows.known_us.between(1, cut)]
    visible = visible.loc[visible.start_us.lt(cut) & visible.lap_duration_s.gt(0)].copy()
    visible["cross_us"] = visible.start_us + (visible.lap_duration_s*1e6).round()
    visible = visible[visible.cross_us <= cut].sort_values(["driver_number", "lap_number"])
    if visible.duplicated(["driver_number", "lap_number"]).any():
        raise ValueError("Cruces repetidos antes de la decisión")
    pit_laps = {}
    if not pits.empty:
        p = pits[pits.session_key == sid]
        reported = _strat_us(p.available_at)
        p = p[(reported > 0) & (reported <= cut) & p.event_us.le(cut)]
        pit_laps = p.groupby("driver_number").lap_number.apply(set).to_dict()
    field, losses = {}, []
    for n, h in visible.groupby("driver_number"):
        state, observed = _strat_state(h, pit_laps.get(n, ()), calibrated, decision)
        losses.extend(observed)
        if state is not None and state["lap"] >= decision-1:
            field[int(n)] = state
    if _STRAT_TARGET not in field or _STRAT_RIVAL not in field or field[_STRAT_TARGET]["lap"] != decision:
        return None, "incomplete_duel_state"
    if field[_STRAT_TARGET]["pending"]:
        return None, "decision_already_taken"
    at_cut = visible.loc[visible.driver_number.eq(_STRAT_TARGET)].iloc[-1]
    if pd.isna(at_cut.rainfall) or bool(at_cut.rainfall) or pd.isna(at_cut.neutralized_at_start) or bool(at_cut.neutralized_at_start):
        return None, "outside_dry_green_model"
    crossings = visible[visible.driver_number.isin((_STRAT_TARGET, _STRAT_RIVAL))].pivot(
        index="lap_number", columns="driver_number", values="cross_us").dropna()
    if crossings.empty:
        return None, "no_common_crossing"
    shared = crossings.iloc[-1]
    gap = (shared[_STRAT_TARGET]-shared[_STRAT_RIVAL])/1e6
    # Prior de cuatro observaciones. El exceso in/out ya incluye paso y calentamiento.
    pit_loss = (4*prior + sum(losses))/(4+len(losses))
    return dict(session_key=sid, field=field, decision=decision, cut=cut, gap=float(gap), gap_lap=int(shared.name),
                distance=distance, pit_loss=pit_loss, pit_pairs=len(losses)), "ok"


def _strat_fixed(state, distance):
    if state["pending"]:
        stop = state["lap"]
    elif len(state["used"]) >= 2:
        return ()
    else:
        fraction = {"HARD": .58, "MEDIUM": .40, "SOFT": .33}[state["compound"]]
        stop = max(state["lap"]+1, round(fraction*distance))
    return ((stop, "MEDIUM" if state["compound"] == "HARD" else "HARD"),)


def _strat_world(ctx, scenario):
    rng = np.random.default_rng([_STRAT_SEED, ctx["session_key"]])
    n = _STRAT_DRAWS
    # Un mismo mundo (y un mismo incidente) para todos los pilotos y todas las decisiones.
    incident = rng.integers(19, 28, n)
    enabled = rng.random(n) < (.35 if scenario == "vsc" else 0.)
    world = dict(scenario=scenario, incident=np.where(enabled, incident, 1000),
                trend=rng.normal(_STRAT_FUEL, .012, n), track=rng.normal(0, .12, n))
    if "risk" in ctx:
        world.update(ctx["risk"])
        # El escenario VSC ya introduce su propia perturbación de estrés.
        if scenario == "vsc":
            world["delay"] = np.zeros_like(world["delay"])
        world["track"] = world["track"] * (world["track_sd"]/.12)
    return world


def _strat_path(ctx, world, n, plan):
    """Cruces simulados, en segundos relativos al reloj común de decisión."""
    state = ctx["field"][n]
    rng = np.random.default_rng([_STRAT_SEED, ctx["session_key"], n])
    laps = np.arange(state["lap"]+1, ctx["distance"]+1)
    age = state["age"] + laps-laps[0]
    compound = np.full(len(laps), state["compound"], dtype="U6")
    for lap, next_compound in plan:
        mask = laps > lap
        compound[mask] = next_compound
        age[mask] = laps[mask]-lap-1 + (2 if next_compound == "SOFT" else 0)
    effects = np.array([state.get("tyres", _STRAT_TYRES)[c] for c in compound])
    drift = effects[:, 1]*age
    if world["scenario"] == "degradation":
        drift *= np.where(compound == "HARD", 1.6, 1.2)
    sigma = state["sigma"]
    pace = (state["pace"] + world["track"] + rng.normal(0, max(.18, sigma*.55), _STRAT_DRAWS))
    life = np.clip(rng.normal(1., .18, _STRAT_DRAWS), .4, 1.8)
    trend = world["trend"] + (state.get("fuel",_STRAT_FUEL)-_STRAT_FUEL)
    duration = (pace[:, None] + trend[:, None]*(laps-ctx.get("decision",_STRAT_CUT))
                + effects[:, 0] + life[:, None]*drift
                + rng.normal(0, sigma, (_STRAT_DRAWS, len(laps))))
    rel = laps-world["incident"][:, None]
    duration[(rel >= 0) & (rel < 3)] += 25.
    if "delay" in world:
        # El choque es común a todos los pilotos para cada vuelta de carrera.
        duration += world["delay"][:,laps]
    # Shock del servicio ligado a la vuelta y al piloto. Evita contar la detención dos veces.
    shocks = rng.normal(0, 1.2, duration.shape)
    for lap, _ in plan:
        out = lap+1-laps[0]
        discount = np.where((lap >= world["incident"]) & (lap < world["incident"]+3), .60, 1.)
        if "delay" in world:
            discount = np.minimum(discount, np.where(world["delay"][:,lap] > 0, .60, 1.))
        loss = (ctx["pit_loss"] + shocks[:, out])*discount
        if lap == plan[0][0] and lap >= laps[0]:
            loss += state.get("penalty_s",0.)
        if out > 0:
            duration[:, out-1] += .12*loss
        duration[:, out] += .88*loss
    elapsed = (ctx["cut"]-state["cross"])/1e6
    duration[:, 0] = np.maximum(elapsed+.001, duration[:, 0])
    return int(laps[0]), np.cumsum(duration, axis=1)-elapsed


def _strat_opponents(ctx, world, rival_plan):
    # Políticas fijas, sin consultar sus tiempos, decisiones ni incidentes posteriores.
    paths = {}
    for n, state in ctx["field"].items():
        if n != _STRAT_TARGET:
            plan = rival_plan if n == _STRAT_RIVAL else _strat_fixed(state, ctx["distance"])
            paths[n] = _strat_path(ctx, world, n, plan)
    return paths


def _strat_field_v3(ctx,world,others,start,path):
    """Comparar cruces de la misma vuelta. Todos los coches comparten la misma trayectoria de incidentes."""
    nums=[_STRAT_TARGET]+list(others)
    width=path.shape[1]
    def aligned(n):
        series=others[n][1]
        if series.shape[1]>=width:return series[:,-width:]
        # Un rival ya cruzó la siguiente vuelta. No inventar sus tiempos anteriores.
        aligned=np.full_like(path,np.nan)
        aligned[:,-series.shape[1]:]=series
        return aligned
    raw=np.stack([path]+[aligned(n) for n in nums[1:]],axis=2)
    prior=np.array([ctx["exposure"].get(n,0.) for n in nums])
    t=np.arange(len(path))[:,None]
    adj=np.zeros_like(raw[:,0,:])
    cost=ctx["traffic_cost"]*(2.5/.8 if world["scenario"]=="traffic" else 1.)
    for j in range(width):
        state=world["regime"][:,j+start]
        # El primer giro ya incorpora el promedio de exposición estimado al corte.
        if j and cost:
            prev=raw[:,j-1,:]
            order=np.argsort(prev,axis=1,kind="stable")
            gap=np.diff(prev[t,order],axis=1)
            blocked=np.zeros_like(adj)
            blocked[t,order[:,1:]]=(gap>0)&(gap<=1.5)
            free=(state==0)&(world["regime"][:,j+start-1]==0)
            adj+=cost*(blocked-prior)*free[:,None]
        cur=raw[:,j,:]+adj
        # Compresión parcial bajo SC. Limitar recuperación al retraso común y mantener el orden.
        mask=np.flatnonzero(state==2)
        if len(mask):
            grid=cur[mask]
            order=np.argsort(grid,axis=1,kind="stable")
            extra=np.nan_to_num(np.diff(np.take_along_axis(grid,order,axis=1),axis=1)-1.2,nan=0.).clip(0)
            reduction=np.minimum(.4*extra.cumsum(1),.6*world["delay"][mask,j+start,None])
            adj[mask[:,None],order[:,1:]]-=reduction
        raw[:,j,:]+=adj
    clock=raw[:,-1,0]
    return raw[:,:,0],clock-raw[:,-1,nums.index(_STRAT_RIVAL)],1+(raw[:,-1,1:]<clock[:,None]).sum(axis=1)


def _strat_run(ctx, world, others, plan, trace=False):
    start, path = _strat_path(ctx, world, _STRAT_TARGET, plan)
    if ctx.get("flow") and world["scenario"]!="vsc":
        path,gap,pos=_strat_field_v3(ctx,world,others,start,path)
        run=(path[:,-1],gap,pos)
        return (run, np.diff(path.mean(axis=0),prepend=0.)) if trace else run
    # Penalidad de reincorporación del piloto tratado. Los rivales tienen trayectoria fija.
    cost = 2.5 if world["scenario"] == "traffic" else .8
    for stop, _ in plan:
        out = stop+1
        crossing = path[:, out-start]
        trapped = np.zeros(_STRAT_DRAWS, dtype=bool)
        for first, other in others.values():
            if first <= out:
                gap = crossing-other[:, out-first]
                trapped |= (gap > 0) & (gap <= 1.5)
        path[:, out-start:] += (cost*trapped)[:, None]
    time = path[:, -1]
    gap = time - others[_STRAT_RIVAL][1][:, -1]
    pos = 1 + sum(other[:, -1] < time for _, other in others.values())
    run = (time, gap, pos)
    return (run, np.diff(path.mean(axis=0), prepend=0.)) if trace else run


def _strat_summary(run):
    result = {}
    for (name, suffix), values in zip((("remaining", "_s"), ("gap", "_s"), ("position", "")), run):
        lo, hi = np.quantile(values, [.05, .95], method="inverted_cdf")
        for metric, val in (("mean", values.mean()), ("p05", lo), ("p95", hi)):
            result[f"{metric}_{name}{suffix}"] = float(val)
    p = float(np.mean(run[1] < 0))
    result.update(p_ahead=p, mc_se_ahead=float(np.sqrt(p*(1-p)/_STRAT_DRAWS)))
    return result


def _strat_metadata(ctx):
    sid = ctx["session_key"]
    year, race, distance, _ = ctx["event"] if "event" in ctx else _STRAT_EVENTS[sid]
    stamp = pd.Timestamp(ctx["cut"], unit="us", tz="UTC")
    return dict(season=year, race_id=race, session_key=sid, driver_number=_STRAT_TARGET,
                rival_number=_STRAT_RIVAL, decision_lap=ctx.get("decision",_STRAT_CUT), cutoff_us=ctx["cut"],
                cutoff_utc=stamp.isoformat().replace("+00:00", "Z"), distance_laps=distance,
                initial_gap_s=ctx["gap"], gap_lap=ctx["gap_lap"], field_size=len(ctx["field"]),
                pit_loss_s=ctx["pit_loss"], prior_pit_pairs=ctx["pit_pairs"],
                model_version=ctx.get("version","strategy-1"), seed=_STRAT_SEED, draws=_STRAT_DRAWS)


def _strat_simulation(ctx):
    if (ctx["field"][_STRAT_TARGET]["used"] != {"MEDIUM"}
            or ctx["field"][_STRAT_RIVAL]["used"] != {"MEDIUM"} or ctx["field"][_STRAT_RIVAL]["pending"]):
        raise ValueError("El inventario de Japón requiere una primera tanda media para ambos pilotos")
    output = []
    for scenario in _STRAT_SCENARIOS:
        world = _strat_world(ctx, scenario)
        # Cubrir una vuelta después de Russell, sin pasar de la fecha prevista del rival.
        normal = _strat_fixed(ctx["field"][_STRAT_RIVAL], ctx["distance"])
        if scenario == "rival_late":
            normal = ((24, "HARD"),)
        others = _strat_opponents(ctx, world, normal)
        reference = _strat_run(ctx, world, others, _STRAT_REFERENCE)[0]
        for plan in _strat_options():
            status = _strat_restriction(ctx, plan)
            stop, compound = plan[0] if plan else (None, None)
            second, next_compound = plan[1] if len(plan) > 1 else (None, None)
            row = dict(**_strat_metadata(ctx), sensitivity=scenario, plan_id=_strat_label(plan),
                       inventory_assumption="1H_new+1S_age2", reference=plan == _STRAT_REFERENCE,
                       first_stop_lap=stop, first_compound=compound, second_stop_lap=second,
                       second_compound=next_compound, feasible=status == "conditional_inventory",
                       restriction=status)
            output.append(row)
            if not row["feasible"]:
                row["draws"] = 0
                continue
            rival = ((min(21, stop+1), "HARD"),) if scenario == "cover" else normal
            if scenario == "cover":
                others[_STRAT_RIVAL] = _strat_path(ctx, world, _STRAT_RIVAL, rival)
            run = _strat_run(ctx, world, others, plan)
            gain = reference-run[0]
            low, high = np.quantile(gain, [.05, .95])
            row.update(**_strat_summary(run), rival_plan=_strat_label(rival),
                       gain_vs_reference_s=float(gain.mean()), p05_gain_s=float(low), p95_gain_s=float(high),
                       mc_se_gain_s=float(gain.std(ddof=1)/np.sqrt(_STRAT_DRAWS)))
    table = pd.DataFrame(output)
    table["rank_time"] = table.groupby("sensitivity").mean_remaining_s.rank(method="min")
    return table.astype({"first_stop_lap": "Int64", "second_stop_lap": "Int64", "rank_time": "Int64"})


def _strat_residuals(tail, prediction, time):
    """Descomposición descriptiva retrospectiva del error de tiempo, sin reentrenar."""
    duration = tail.lap_duration_s.to_numpy(dtype=float)
    errors = prediction-duration
    control = (tail.neutralized_at_start.eq(True) | tail.caution_during_lap.eq(True)
               | tail.rainfall.eq(True)).fillna(False).to_numpy(dtype=bool)
    pit = ~control & (tail.is_pit_in_lap.eq(True) | tail.is_pit_out_lap.eq(True)).fillna(False).to_numpy(dtype=bool)
    other = ~(control | pit)
    return dict(control_laps=int(control.sum()), control_error_s=float(errors[control].sum()),
                pit_laps=int(pit.sum()), pit_error_s=float(errors[pit].sum()),
                other_laps=int(other.sum()), other_error_s=float(errors[other].sum()),
                clock_error_s=float(duration.sum()-time))


def _strat_validation(data, ctx):
    """Rama retrospectiva. Solo se fijan las acciones posteriores del duelo para evaluar el modelo."""
    sid = ctx["session_key"]
    rows = data["laps"]
    rows = rows[rows.session_key == sid]
    plans, finish = {}, {}
    meta = _strat_metadata(ctx)
    # Contraste sin conocer siquiera las paradas. Se sella antes de leer las acciones reales.
    world = _strat_world(ctx, "base")
    fixed = {n: _strat_fixed(ctx["field"][n], ctx["distance"]) for n in (_STRAT_TARGET, _STRAT_RIVAL)}
    others = _strat_opponents(ctx, world, fixed[_STRAT_RIVAL])
    prior_draws = _strat_run(ctx, world, others, fixed[_STRAT_TARGET])
    prior = _strat_summary(prior_draws)
    if ctx.get("audit"):
        meta.update({"prior_"+k:v for k,v in prior.items() if k not in ("mean_remaining_s","mean_gap_s","p_ahead")})
        meta["prior_median_s"] = float(np.median(prior_draws[0]))
    meta.update(prior_plan=_strat_label(fixed[_STRAT_TARGET]), prior_rival_plan=_strat_label(fixed[_STRAT_RIVAL]),
                prior_mean_remaining_s=prior["mean_remaining_s"], prior_mean_gap_s=prior["mean_gap_s"],
                prior_p_ahead=prior["p_ahead"])
    for n in (_STRAT_TARGET, _STRAT_RIVAL):
        driver = rows.loc[rows.driver_number == n].sort_values("lap_number")
        last = ctx["field"][n]["lap"]
        tail = driver.loc[driver.lap_number >= last]
        if ctx.get("window"):
            tail = tail[tail.lap_number <= ctx["distance"]]
        if tail.lap_number.tolist() != list(range(last, ctx["distance"]+1)):
            return dict(**meta, evaluation_status="incomplete_distance")
        if not tail.compound.isin(_STRAT_TYRES).all():
            return dict(**meta, evaluation_status="wet_or_unknown")
        if tail.lap_duration_s.isna().any() or pd.isna(tail.iloc[-1].start_us):
            return dict(**meta, evaluation_status="missing_finish_clock")
        changes = tail[tail.stint_number.diff().fillna(0) != 0]
        plans[n] = tuple((int(r.lap_number)-1, r.compound) for r in changes.itertuples())
        finish[n] = tail.iloc[-1]
    others[_STRAT_RIVAL] = _strat_path(ctx, world, _STRAT_RIVAL, plans[_STRAT_RIVAL])
    run, trace = _strat_run(ctx, world, others, plans[_STRAT_TARGET], trace=True)
    metrics = _strat_summary(run)
    if ctx.get("audit"):
        meta["median_s"] = float(np.median(run[0]))
    # El resultado final se abre únicamente cuando los tiempos simulados ya están fijados.
    crossed = [r.start_us + round(r.lap_duration_s*1e6) for r in finish.values()]
    time = (crossed[0]-ctx["cut"])/1e6
    gap = (crossed[0]-crossed[1])/1e6
    leaders = rows[rows.lap_number.eq(ctx["distance"]) & rows.driver_number.isin(ctx["field"])]
    position = 1 + int(((leaders.start_us + (leaders.lap_duration_s*1e6).round()) < crossed[0]).sum())
    tail = rows.loc[rows.driver_number.eq(_STRAT_TARGET) & rows.lap_number.gt(ctx.get("decision",_STRAT_CUT))].sort_values("lap_number")
    if ctx.get("window"):
        tail = tail.loc[tail.lap_number <= ctx["distance"]]
    breakdown = _strat_residuals(tail, trace, time)
    entries = data["entries"]
    classified = entries[(entries.session_key == sid) & (entries.gap_unit == "seconds")].set_index("driver_number")
    classification_gap = np.nan
    if not ctx.get("window") and {_STRAT_TARGET, _STRAT_RIVAL}.issubset(classified.index):
        classification_gap = classified.at[_STRAT_TARGET, "gap_value"]-classified.at[_STRAT_RIVAL, "gap_value"]
    return dict(**meta, **metrics, **breakdown, evaluation_status="conditional_actions",
                observed_plan=_strat_label(plans[_STRAT_TARGET]), observed_rival_plan=_strat_label(plans[_STRAT_RIVAL]),
                actual_remaining_s=time, actual_gap_s=gap, classification_gap_s=classification_gap,
                classification_position=None if ctx.get("window") else finish[_STRAT_TARGET].finish_position,
                prior_time_error_s=prior["mean_remaining_s"]-time, prior_gap_error_s=prior["mean_gap_s"]-gap,
                actual_position=position, position_error=metrics["mean_position"]-position,
                time_error_s=metrics["mean_remaining_s"]-time, gap_error_s=metrics["mean_gap_s"]-gap,
                time_in_90=metrics["p05_remaining_s"] <= time <= metrics["p95_remaining_s"],
                gap_in_90=metrics["p05_gap_s"] <= gap <= metrics["p95_gap_s"],
                position_in_90=metrics["p05_position"] <= position <= metrics["p95_position"],
                brier_ahead=(metrics["p_ahead"]-float(gap < 0))**2)


def strategy_analysis(data):
    """Función pura. Las etiquetas posteriores nunca alimentan el escenario de Japón."""
    laps, pits = data["laps"], data["pits"]
    ctx, reason = _strat_context(laps, pits, 10006)
    if ctx is None:
        raise ValueError("Suzuka 2025 sin corte elegible: "+reason)
    simulation = _strat_simulation(ctx)
    validation = []
    for sid, (year, race, _, _) in _STRAT_EVENTS.items():
        if sid not in set(laps.session_key):
            continue
        state, status = _strat_context(laps, pits, sid)
        if state is None:
            validation.append(dict(season=year, race_id=race, session_key=sid, evaluation_status=status))
        else:
            validation.append(_strat_validation(data, state))
    evaluation = pd.DataFrame(validation)
    integer = ("driver_number", "rival_number", "decision_lap", "cutoff_us", "distance_laps",
               "gap_lap", "field_size", "prior_pit_pairs", "seed", "draws", "actual_position",
               "classification_position", "control_laps", "pit_laps", "other_laps")
    evaluation = evaluation.astype({k: "Int64" for k in integer if k in evaluation})
    evaluation = evaluation.astype({k: "boolean" for k in evaluation if k.endswith("_in_90")})
    return {"StrategySimulation": simulation, "StrategyValidation": evaluation}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Comparación retrospectiva de las señales de Japón 2025. Sin llamadas de red."""
import numpy as np
import pandas as pd


def _tel_flow(frame, lap, channels):
    f = frame.loc[(frame.session_key == lap.session_key) & (frame.driver_number == lap.driver_number) &
                  (frame.lap_number == lap.lap_number)].sort_values("sample_time_us")
    if len(f) < 2 or f.sample_time_us.duplicated().any():
        raise ValueError("Muestras insuficientes o reloj duplicado")
    if "driver_id" in f and not f.driver_id.eq(lap.driver_id).all():
        raise ValueError("Identidad de telemetría incorrecta")
    # Las muestras de otra vuelta jamás se usan para extrapolar los extremos.
    stamps = f.sample_time_us.to_numpy(dtype=float)
    if not ((stamps >= lap.start_us) & (stamps < lap.end_us)).all():
        raise ValueError("Muestra fuera de ventana")
    t = (stamps - lap.start_us) / 1e6
    gaps = np.diff(np.r_[0., t, lap.lap_duration_s])
    if max(gaps[0], gaps[-1]) > .5 or gaps.max() > 1.5 or gaps.min() < 0:
        raise ValueError("Hueco excesivo en telemetría")
    values = {c: f[c].to_numpy(dtype=float) for c in channels}
    if not all(np.isfinite(a).all() for a in values.values()):
        raise ValueError("Canal sin datos válidos")
    return t, values, float(gaps.max())


def _tel_prepare(data, lap):
    duration = float(lap.lap_duration_s)
    sectors = np.array([lap.sector_1_s, lap.sector_2_s, lap.sector_3_s], dtype=float)
    trim = duration - (lap.end_us - lap.start_us) / 1e6
    if (not lap.pace_ok or not np.isfinite(duration) or not -.000001 <= trim <= .25 or
            not np.all(sectors > 0) or abs(sectors.sum() - duration) > .003):
        raise ValueError("Reloj o sectores incompatibles con la vuelta completa")
    tc, car, cg = _tel_flow(data["cars"], lap, ["speed", "rpm", "n_gear", "throttle", "brake"])
    tl, xyz, lg = _tel_flow(data["locations"], lap, ["x", "y", "z"])
    if ((car["speed"] <= 0).any() or (car["speed"] > 450).any() or
            not np.isin(car["brake"], [0, 100]).all() or not np.isin(car["n_gear"], np.arange(9)).all() or
            (car["rpm"] < 0).any() or ((car["throttle"] < 0) | (car["throttle"] > 100)).any()):
        raise ValueError("Canales de automóvil fuera de rango")
    xy_steps = np.hypot(np.diff(xyz["x"]), np.diff(xyz["y"]))
    rate = xy_steps / np.diff(tl)
    if np.median(rate) <= 0 or rate.max() > 10 * np.median(rate):
        raise ValueError("Trayectoria inmóvil o salto de coordenadas")
    edges = np.r_[0., sectors[0], sectors[0] + sectors[1], duration]
    # Integrar velocidad. Las coordenadas del proveedor sirven para visualización,
    # sin asumir una relación exacta de sus unidades con los metros de la pista.
    clock = np.unique(np.r_[tc, edges])
    speed = np.interp(clock, tc, car["speed"]) / 3.6
    distance = np.r_[0., np.cumsum(np.diff(clock) * (speed[:-1] + speed[1:]) / 2)]
    progress = 100 * distance / distance[-1]
    return dict(lap=lap, tc=tc, car=car, tl=tl, xyz=xyz, max_car=cg, max_xyz=lg, trim=trim,
                clock=clock, distance=distance, progress=progress, edges=edges,
                anchors=np.interp(edges, clock, progress))


def _tel_support(t, query):
    right = np.clip(np.searchsorted(t, query), 1, len(t) - 1)
    left = right - 1
    nearest = np.where(np.abs(t[left] - query) <= np.abs(t[right] - query), left, right)
    edge = (query < t[0]) | (query > t[-1])
    gap = np.where(edge, abs(query - t[nearest]), t[right] - t[left])
    return nearest, np.where(query == t[nearest], 0., gap), edge


def _tel_trace(v, boundaries):
    r, tc, tl, car = v["lap"], v["tc"], v["tl"], v["car"]
    grid = np.linspace(0, 100, 201)
    # Transformación monótona por tramos entre las líneas de cronometraje.
    native = np.interp(grid, boundaries, v["anchors"])
    elapsed = np.interp(native, v["progress"], v["clock"])
    raw_elapsed = np.interp(grid, v["progress"], v["clock"])
    car_idx, car_gap, car_edge = _tel_support(tc, elapsed)
    _, xyz_gap, xyz_edge = _tel_support(tl, elapsed)
    edge = car_edge | xyz_edge
    low_precision = edge | (car_gap > .600001) | (xyz_gap > .600001)
    sector = np.searchsorted(boundaries[1:-1], grid, side="right") + 1
    return pd.DataFrame(dict(
        season=r.season, race_id=r.race_id, session_key=r.session_key, driver_number=r.driver_number,
        driver_code=r.driver_code, person_id=r.person_id, lap_number=r.lap_number, compound=r.compound,
        tyre_age_at_lap_start=r.tyre_age_at_lap_start, sector=sector, progress_pct=grid,
        distance_est_m=native * v["distance"][-1] / 100, elapsed_s=elapsed,
        speed_kmh=np.interp(elapsed, tc, car["speed"]), throttle_pct=np.interp(elapsed, tc, car["throttle"]),
        brake_pct=car["brake"][car_idx].astype(int), gear=car["n_gear"][car_idx].astype(int),
        rpm=np.interp(elapsed, tc, car["rpm"]),
        **{axis: np.interp(elapsed, tl, x) for axis, x in v["xyz"].items()},
        car_gap_s=car_gap, location_gap_s=xyz_gap, edge_held=edge, low_precision=low_precision,
        anchor_correction_s=elapsed - raw_elapsed))


def _tel_section(v, lo, hi, boundaries):
    tc, car = v["tc"], v["car"]
    start, end = v["edges"][[lo, hi]]
    duration = end - start
    # Cada muestra ocupa hasta el punto medio con sus vecinas. Las duraciones
    # usan el reloj observado, nunca el número de nodos del trazado normalizado.
    mid = (tc[:-1] + tc[1:]) / 2
    weights = np.diff(np.clip(np.r_[0., mid, v["edges"][-1]], start, end))
    brakes = car["brake"] > 0
    full = car["throttle"] >= 95
    onsets = np.flatnonzero((~brakes[:-1]) & brakes[1:] & (mid >= start) & (mid < end))
    first = np.nan
    if len(onsets):
        i = onsets[0]
        if tc[i + 1] - tc[i] <= .600001:
            pct = np.interp(mid[i], v["clock"], v["progress"])
            first = np.interp(pct, v["anchors"], boundaries)
    # Aceleración positiva durante intervalos cortos de acelerador sostenido.
    dt = np.diff(tc)
    accel = np.diff(car["speed"]) / 3.6 / dt
    valid = (full[:-1] & full[1:] & (tc[:-1] >= start) & (tc[1:] <= end) & (dt <= .600001) & (accel > 0))
    return dict(time_s=duration, mean_kmh=np.average(car["speed"], weights=weights),
                braking_s=np.sum(weights[brakes]), full_throttle_s=np.sum(weights[full]),
                accel_mps2=np.average(accel[valid], weights=dt[valid]) if valid.any() else np.nan,
                accel_support_s=dt[valid].sum(), first_brake_pct=first, brake_events=len(onsets),
                car_samples=int(((tc >= start) & (tc < end)).sum()),
                location_samples=int(((v["tl"] >= start) & (v["tl"] < end)).sum()))


def telemetry_analysis(data) -> dict[str, pd.DataFrame]:
    """Dos pilotos, cuatro vueltas completas, ocho trazas y dieciséis comparativas."""
    laps = data["laps"]
    keep = (laps.session_key.eq(10006) & laps.driver_number.isin([16, 63]) & laps.lap_number.between(15, 18))
    races = laps.loc[keep].sort_values(["lap_number", "driver_number"])
    expected = {(lap, n) for lap in range(15, 19) for n in (16, 63)}
    keys = set(zip(races.lap_number, races.driver_number))
    if len(races) != 8 or keys != expected or not (races.season.eq(2025) & races.race_id.eq(1256)).all():
        raise ValueError("Faltan las ocho vueltas únicas de Japón 2025")
    values = {}
    for row in races.itertuples(index=False):
        if row.driver_code != {16: "LEC", 63: "RUS"}[row.driver_number]:
            raise ValueError("Piloto fuera de la comparación")
        values[row.lap_number, row.driver_number] = _tel_prepare(data, row)
    boundaries = np.median([v["anchors"] for v in values.values()], axis=0)
    length = np.median([v["distance"][-1] for v in values.values()])
    if any(np.max(np.abs(v["anchors"] - boundaries)) > 1 or
           abs(v["distance"][-1] / length - 1) > .03 for v in values.values()):
        raise ValueError("Las distancias relativas no concuerdan entre vueltas")
    traces, rows = [], []
    for lap in range(15, 19):
        a, b = values[lap, 16], values[lap, 63]
        lec, rus = _tel_trace(a, boundaries), _tel_trace(b, boundaries)
        delta = lec.elapsed_s - rus.elapsed_s
        for trace in (lec, rus):
            traces.append(trace.assign(lec_minus_rus_s=delta))
        for label, lo, hi in [("S1", 0, 1), ("S2", 1, 2), ("S3", 2, 3), ("LAP", 0, 3)]:
            left = _tel_section(a, lo, hi, boundaries)
            right = _tel_section(b, lo, hi, boundaries)
            diff = left["time_s"] - right["time_s"]
            inside = lec.sector.between(lo + 1, hi)
            caution = lec.low_precision | rus.low_precision
            sensitivity = (lec.anchor_correction_s - rus.anchor_correction_s).abs()
            rows.append(dict(season=2025, race_id=1256, session_key=10006, lap_number=lap, section=label,
                             from_pct=boundaries[lo], to_pct=boundaries[hi],
                             **{"lec_" + k: v for k, v in left.items()},
                             **{"rus_" + k: v for k, v in right.items()},
                             lec_minus_rus_s=diff, faster="TIE" if abs(diff) < .0005 else "LEC" if diff < 0 else "RUS",
                             braking_delta_s=left["braking_s"] - right["braking_s"],
                             full_throttle_delta_s=left["full_throttle_s"] - right["full_throttle_s"],
                             accel_delta_mps2=left["accel_mps2"] - right["accel_mps2"],
                             low_precision_pct=100 * caution[inside].mean(),
                             max_alignment_change_s=sensitivity[inside].max(),
                             lap_max_car_gap_s=max(a["max_car"], b["max_car"]),
                             lap_max_location_gap_s=max(a["max_xyz"], b["max_xyz"]),
                             lap_clock_trim_s=max(a["trim"], b["trim"]),
                             lec_lap_distance_est_m=a["distance"][-1], rus_lap_distance_est_m=b["distance"][-1]))
    return {"TelemetryTrace": pd.concat(traces, ignore_index=True), "TelemetryContrast": pd.DataFrame(rows)}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Contraste independiente de pérdida de boxes. Solo datos anteriores a Suzuka 2025."""
import numpy as np
import pandas as pd


_STRAT_HISTORY = {2023: (9173, "2023-09-24"), 2024: (9496, "2024-04-07")}
_STRAT_WINDOW = ["prev3_s", "prev2_s", "prev1_s", "in_s", "out_s"]
_STRAT_METHOD = "sessions+laps+pit+race_control:five_laps_v1"


def _strat_history_flags(messages):
    """Intervalos conservadores de precaución. Un anuncio de fin no levanta una neutralización."""
    from datetime import datetime
    opened, intervals = {}, []
    for row in sorted(messages, key=lambda r: datetime.fromisoformat(r["date"])):
        stamp = datetime.fromisoformat(row["date"])
        msg = row["message"].upper()
        if "SAFETY CAR DEPLOYED" in msg or "VSC DEPLOYED" in msg or row.get("flag") == "RED":
            opened.setdefault("track", stamp)
        if "YELLOW" in (row.get("flag") or ""):
            opened.setdefault(row.get("sector"), stamp)
        if row.get("flag") in ("CLEAR", "GREEN"):
            keys = list(opened) if row.get("scope") == "Track" else [row.get("sector")]
            for key in keys:
                if key in opened:
                    intervals.append((opened.pop(key), stamp, key == "track"))
    if opened:
        raise ValueError("Señal de pista sin cierre en histórico")
    return intervals


def _strat_history_extract(cache):
    """Reducción local de los siete JSON históricos. Sin llamadas externas ni acceso a Fabric."""
    from datetime import datetime, timedelta
    from pathlib import Path
    import hashlib
    import json

    cache = Path(cache)
    sessions = json.loads((cache/"sessions.json").read_bytes())
    result = []
    for year, (sid, day) in _STRAT_HISTORY.items():
        session, = [s for s in sessions if s["session_key"] == sid and s["year"] == year]
        if (session["session_type"] != "Race" or session["session_name"] != "Race"
                or session["circuit_short_name"] != "Suzuka" or session["date_start"][:10] != day
                or session.get("is_cancelled")):
            raise ValueError("Identidad de carrera histórica no válida")
        blobs = [(cache/f"{year}-{dataset}.json").read_bytes() for dataset in ("laps", "pit", "race_control")]
        laps, pits, control = [json.loads(blob) for blob in blobs]
        if any(not batch or any(row["session_key"] != sid or row["meeting_key"] != session["meeting_key"]
                               for row in batch) for batch in (laps, pits, control)):
            raise ValueError("Datos de otra sesión o bloque vacío")
        digest = hashlib.sha256(b"\n".join(blobs)).hexdigest()
        flags = _strat_history_flags(control)
        index = {(lap["driver_number"], lap["lap_number"]): lap for lap in laps}
        entrances = {(pit["driver_number"], pit["lap_number"]) for pit in pits}
        if len(index) != len(laps) or len(entrances) != len(pits):
            raise ValueError("Clave duplicada en muestra histórica")
        for pit in pits:
            n, k = pit["driver_number"], pit["lap_number"]
            window = [index.get((n, lap), {}) for lap in range(k-3, k+2)]
            clocks, durations, warnings = [], [], []
            for lap in window:
                duration = lap.get("lap_duration")
                start = datetime.fromisoformat(lap["date_start"]) if lap.get("date_start") else None
                if start and duration:
                    clocks.append(start)
                    end = start+timedelta(seconds=duration)
                    warnings.extend(track for lo, hi, track in flags if start < hi and end > lo)
                durations.append(duration)
            adjacent = any((n, i) in entrances for i in (k-4, k-3, k-2, k-1, k+1))
            result.append(dict(season=year, gp_slug="japan", local_date=day, session_key=sid,
                               meeting_key=session["meeting_key"], source="OpenF1", source_version="v1",
                               method=_STRAT_METHOD, source_sha256=digest, driver_number=n, pit_lap=k,
                               pit_utc=pit["date"], lane_s=pit.get("lane_duration"),
                               **dict(zip(_STRAT_WINDOW, durations)), neutralized=any(warnings),
                               caution=bool(warnings), clock_valid=len(clocks) == 5 and
                               all(a < b for a, b in zip(clocks, clocks[1:])),
                               adjacent_stop=adjacent or any(lap.get("is_pit_out_lap") for lap in window[:4]),
                               pit_out_confirmed=window[-1].get("is_pit_out_lap") is True))
    return result


def history_analysis(rows):
    """Construye detalle y contraste temporal sin mover parámetros del motor de estrategia."""
    frame = pd.DataFrame(rows).copy()
    identity = {(y, s, d) for y, (s, d) in _STRAT_HISTORY.items()}
    if (frame.empty or set(zip(frame.season, frame.session_key, frame.local_date)) != identity
            or not frame.gp_slug.eq("japan").all() or not frame.source.eq("OpenF1").all()
            or not frame.source_version.eq("v1").all() or not frame.method.eq(_STRAT_METHOD).all()
            or frame.duplicated(["session_key", "driver_number", "pit_lap"]).any()):
        raise ValueError("Muestra histórica incompleta, repetida o fuera del alcance de Suzuka")
    for col in ("neutralized", "caution", "clock_valid", "adjacent_stop", "pit_out_confirmed"):
        if frame[col].isna().any() or not pd.api.types.is_bool_dtype(frame[col]):
            raise ValueError("Marca de calidad histórica no válida")
    for col in _STRAT_WINDOW+["lane_s"]:
        frame[col] = pd.to_numeric(frame[col], errors="raise").astype(float)
    times = frame[_STRAT_WINDOW]
    prev = times.iloc[:, :3]
    frame["prev_pace_s"] = prev.median(axis=1, skipna=False)
    frame["raw_excess_s"] = frame.in_s+frame.out_s-2*frame.prev_pace_s
    # Se rechaza una referencia inestable, nunca un resultado por alejarse de 22 s.
    rules = {
        "neutralized_or_red": frame.neutralized,
        "sector_flag": frame.caution,
        "standing_start": frame.pit_lap.le(4),
        "missing_or_invalid_lap": ~frame.clock_valid | ~np.isfinite(times).all(axis=1) | times.le(0).any(axis=1),
        "overlapping_stop": frame.adjacent_stop,
        "unconfirmed_exit": ~frame.pit_out_confirmed,
        "unstable_reference": prev.max(axis=1) > 1.2*prev.min(axis=1),
    }
    frame["exclusion"] = np.select(list(rules.values()), list(rules), default="ok")
    frame["eligible"] = frame.exclusion.eq("ok")
    frame["net_loss_s"] = frame.raw_excess_s.where(frame.eligible)
    frame = frame.sort_values(["season", "driver_number", "pit_lap"]).reset_index(drop=True)
    summaries = []
    prior = None
    for year, group in frame.groupby("season", sort=True):
        if group.source_sha256.nunique() != 1:
            raise ValueError("Más de una extracción para la misma carrera")
        valid = group[group.eligible]
        loss = valid.net_loss_s
        if not len(loss):
            raise ValueError("Sin paradas históricas elegibles")
        q1, median, q3 = loss.quantile([.25, .5, .75])
        summaries.append(dict(season=int(year), gp_slug="japan", session_key=int(group.session_key.iloc[0]),
                              source="OpenF1", source_version="v1", method=_STRAT_METHOD,
                              source_sha256=group.source_sha256.iloc[0], n_total=len(group), n_eligible=len(loss),
                              n_drivers=valid.driver_number.nunique(), n_neutralized=int(group.neutralized.sum()),
                              p25_net_loss_s=q1, median_net_loss_s=median, p75_net_loss_s=q3,
                              median_lane_s=valid.lane_s.median(), assumption_s=22.,
                              median_minus_assumption_s=median-22., mae_vs_assumption_s=(loss-22.).abs().mean(),
                              previous_year_median_s=prior,
                              mae_vs_previous_year_s=(loss-prior).abs().mean() if prior is not None else None))
        prior = median
    return {"StrategyPitHistory": frame, "StrategyPitBenchmark": pd.DataFrame(summaries)}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Calibración temporal del simulador sobre vueltas publicadas y mensajes de control."""
import numpy as np
import pandas as pd
import re


_CAL_FREEZE = 1790812800000000  # 2026-10-01T00:00:00Z
_CAL_VERSION = "strategy-2"
_CAL_WINDOWS = 30

def _cal_known(control, cut):
    """Filtra primero tanto la fecha del hecho como la de disponibilidad."""
    if control.empty:return control
    known = _strat_us(control.available_at)
    mask = (known > 0) & (known <= cut) & control.event_us.between(1, cut)
    return control.loc[mask].sort_values(["event_us", "sequence_number"])

def _cal_messages(known):
    state = "green"
    pending = {}
    for row in known.itertuples():
        msg = row.message.strip().upper()
        if msg in ("VIRTUAL SAFETY CAR DEPLOYED", "VSC DEPLOYED"):
            state = "vsc"
        elif msg == "SAFETY CAR DEPLOYED":
            state = "sc"
        elif "RACE SUSPENDED" in msg:
            state = "red"
        elif (state != "red" and msg == "TRACK CLEAR") or msg in ("RACE RESUMED","SESSION RESUMED","SESSION STARTED"):
            state = "green"
        elif state == "red" and ("RACE WILL RESUME" in msg or "RACE RESUMED AT" in msg):
            # El anuncio no garantiza que el reinicio ya haya ocurrido.
            continue
        match = re.search(r"(?:(PENALTY SERVED) - )?((\d+) SECOND TIME PENALTY FOR CAR (\d+)\b.*)", msg)
        if match and "CANCELLED" not in msg and "WITHDRAWN" not in msg:
            key = match[2]
            if match[1]:
                pending.pop(key, None)
            else:
                pending[key] = (int(match[4]), int(match[3]))
    penalties = {}
    for car, sec in pending.values():
        penalties[car] = penalties.get(car, 0) + sec
    return state, penalties

def _cal_profile(rows, control):
    """Exceso relativo por vuelta de un GP terminado. Un GP aporta un bloque temporal."""
    if (control.message.str.contains("RACE SUSPENDED", regex=False).any()
            or rows.rainfall.eq(True).any() or rows.lap_number.max() < 31):
        return None
    running = rows.loc[rows.lap_number.gt(1) & rows.lap_duration_s.gt(0)
                       & rows.is_pit_in_lap.eq(False) & rows.is_pit_out_lap.eq(False)]
    green = running.loc[running.neutralized_at_start.eq(False) & running.caution_during_lap.eq(False)
                        & running.rainfall.eq(False), "lap_duration_s"]
    if len(green) < 100:
        return None
    bylap = running.groupby("lap_number").agg(
        pace=("lap_duration_s","median"), n=("lap_duration_s","count"),
        sc=("neutralized_at_start","mean"), caution=("caution_during_lap","mean"))
    base = float(green.median())
    # No trasladar diferencias de ritmo ordinarias al bloque de incidentes.
    excess = bylap.pace/base - 1.
    mask = ((bylap.sc.gt(0) | bylap.caution.gt(.1)) & bylap.n.ge(3) & excess.between(.06, 1.5))
    return excess.where(mask, 0.).reindex(range(2, int(rows.lap_number.max())+1), fill_value=0.).to_numpy(float)

def _cal_risk(ctx, bank, prefix):
    """Remuestreo uniforme por GP y luego por origen circular, común a toda la parrilla."""
    rng = np.random.default_rng([_STRAT_SEED, int(ctx["session_key"]), 2])
    n = _STRAT_DRAWS
    distance = ctx["distance"]
    decision = ctx.get("decision",18)
    horizon = distance-decision
    clock = np.zeros((n,distance+1))
    field_pace = float(np.median([v["pace"] for v in ctx["field"].values()]))
    if bank:
        selection = rng.integers(len(bank),size=n)
        for i, (_, profile) in enumerate(bank):
            ids = np.flatnonzero(selection==i)
            offset = rng.integers(len(profile),size=len(ids))
            ix = (offset[:,None]+np.arange(horizon)[None,:]) % len(profile)
            clock[ids,decision+1:] = field_pace*profile[ix]
    # Incertidumbre compartida por ritmo. Cambios observables de la parrilla entre dos tramos.
    ok = prefix.loc[prefix.lap_number.between(decision-11,decision) & prefix.rainfall.eq(False)
                    & prefix.neutralized_at_start.eq(False) & prefix.lap_duration_s.between(.9*field_pace,1.1*field_pace)]
    shifts=[]
    for _,g in ok.groupby("driver_number"):
        a=g.loc[g.lap_number.le(decision-6),"lap_duration_s"]
        b=g.loc[g.lap_number.gt(decision-6),"lap_duration_s"]
        if min(len(a),len(b))>=3:
            shifts.append(float(a.median()-b.median()))
    # Con pocas referencias usar la variabilidad de vuelta de la parrilla como respaldo.
    scale = (float(np.median(np.abs(shifts))) if len(shifts)>=5 else
             float(np.median([v["sigma"] for v in ctx["field"].values()])))
    return dict(delay=clock,track_sd=float(np.clip(scale,.25,.9)))

def _cal_prepare(rows, pits, control, sid, event, bank, benchmark, decision=18):
    rows=rows.loc[rows.session_key.eq(sid)]
    if not control.empty:
        control=control.loc[control.session_key.eq(sid)]
    ctx, why = _strat_context(rows, pits, sid, event=event, calibrated=True, decision=decision)
    if ctx is None:
        return None, why
    cut=ctx["cut"]
    regime, pending = _cal_messages(_cal_known(control,cut))
    if regime!="green":
        return None, "active_"+regime
    known = _strat_us(rows.available_at)
    mask = ((known>0)&(known<=cut)&rows.start_us.lt(cut)&rows.lap_duration_s.gt(0)
            & (rows.start_us+(rows.lap_duration_s*1e6).round()).le(cut))
    prefix=rows.loc[mask]
    for n,state in ctx["field"].items():
        state["penalty_s"]=float(pending.get(n,0))
    if sid in (10006,11253):
        prior = benchmark.loc[benchmark.season.lt(event[0]) & benchmark.gp_slug.eq("japan"),"median_net_loss_s"]
        if len(prior):
            ctx["pit_loss"] += (float(prior.median())-event[3])*4/(4+ctx["pit_pairs"])
    ctx.update(event=event, audit=True, version=_CAL_VERSION, risk=_cal_risk(ctx,bank,prefix))
    return ctx, "ok"

def _cal_score(trial, prior):
    pre = "prior_" if prior else ""
    target = trial["actual_remaining_s"]
    low=trial[pre+"p05_remaining_s"]
    high=trial[pre+"p95_remaining_s"]
    mean=trial[pre+"mean_remaining_s"]
    median=trial[pre+"median_s"]
    gap=trial["actual_gap_s"]
    pos=trial["actual_position"]
    penalty=max(0.,low-target,target-high)
    return dict(plan=trial["prior_plan" if prior else "observed_plan"],
        rival_plan=trial["prior_rival_plan" if prior else "observed_rival_plan"],
        estimate_s=mean,median_s=median,p05_s=low,p95_s=high,width_s=high-low,actual_s=target,
        error_s=mean-target,median_error_s=median-target,covered=bool(low<=target<=high),
        interval_score_s=high-low+20*penalty,
        gap_error_s=trial[pre+"mean_gap_s"]-gap,
        gap_covered=bool(trial[pre+"p05_gap_s"]<=gap<=trial[pre+"p95_gap_s"]),
        brier=(trial[pre+"p_ahead"]-float(gap<0))**2,
        position_error=trial[pre+"mean_position"]-pos,
        position_covered=bool(trial[pre+"p05_position"]<=pos<=trial[pre+"p95_position"]))

def _cal_update(rows, ctx):
    # Esta rama no abre el plan posterior de ninguno de los pilotos.
    world=_strat_world(ctx,"base")
    fixed={n:_strat_fixed(ctx["field"][n],ctx["distance"]) for n in (_STRAT_TARGET,_STRAT_RIVAL)}
    others=_strat_opponents(ctx,world,fixed[_STRAT_RIVAL])
    eta=_strat_run(ctx, world, others, fixed[_STRAT_TARGET])[0]
    low, high=np.quantile(eta,[.05,.95],method="inverted_cdf")
    result=dict(cutoff_us=ctx["cut"],plan=_strat_label(fixed[_STRAT_TARGET]),
                estimate_s=float(eta.mean()),median_s=float(np.median(eta)),p05_s=float(low),p95_s=float(high))
    finish=rows.loc[rows.driver_number.eq(_STRAT_TARGET)&rows.lap_number.eq(ctx["distance"])]
    if len(finish)!=1 or finish[["start_us","lap_duration_s"]].isna().any().any():
        return dict(**result,status="missing_finish_clock")
    last=finish.iloc[0]
    actual=(int(last.start_us)+round(last.lap_duration_s*1e6)-ctx["cut"])/1e6
    return dict(**result,status="scored",actual_s=actual,error_s=result["estimate_s"]-actual,
                covered=bool(low<=actual<=high),interval_score_s=float(high-low+20*max(0.,low-actual,actual-high)))

def _cal_aggregate(out):
    records=[]
    scored=out.loc[out.status.eq("scored")]
    for label,group in (("original",scored[scored.design.eq("finish")]),
                        ("additional",scored[scored.design.eq("v48")]),
                        ("late_additional",scored[scored.design.eq("v48")&scored.frozen])):
        for (engine,scope),g in group.groupby(["engine","scope"]):
            records.append(dict(cohort=label,engine=engine,scope=scope,n_gp=len(g),
                mae_s=g.error_s.abs().mean(),median_mae_s=g.median_error_s.abs().mean(),
                bias_s=g.error_s.mean(),hits=int(g.covered.sum()),width_s=g.width_s.mean(),
                interval_score_s=g.interval_score_s.mean(),gap_mae_s=g.gap_error_s.abs().mean(),
                gap_hits=int(g.gap_covered.sum()),position_mae=g.position_error.abs().mean(),
                position_hits=int(g.position_covered.sum()),brier=g.brier.mean()))
    return pd.DataFrame(records)

def calibration_analysis(data, benchmark):
    """Fija el futuro de interés antes de leer resultados. V48 es un horizonte común de 30 vueltas."""
    races=data["sessions"].sort_values(["start_us","session_key"])
    laps=data["laps"]
    labels=[]
    updates=[]
    finished=[]
    plans=None
    for session in races.itertuples():
        sid=int(session.session_key)
        rows=laps.loc[laps.session_key.eq(sid)]
        control=data["control"].loc[data["control"].session_key.eq(sid)]
        pits=data["pits"].loc[data["pits"].session_key.eq(sid)]
        if rows.empty:continue
        freeze=min(int(session.start_us),_CAL_FREEZE)
        bank=[(key,profile) for end,key,profile in finished if end<freeze]
        year=int(session.season)
        race=int(session.race_id)
        extra=sid not in _STRAT_EVENTS
        event=(year,race,18+_CAL_WINDOWS,22.) if extra else _STRAT_EVENTS[sid]
        meta=dict(session_key=sid,season=year,race_id=race,gp_slug=str(rows.gp_slug.iloc[0]),
                  design="v48" if extra else "finish",frozen=session.start_us>=_CAL_FREEZE,
                  bank_size=len(bank),bank_sessions=",".join(str(k) for k,_ in bank),cut_lap=18,end_lap=event[2])
        tuned, reason=_cal_prepare(rows,pits,control,sid,event,bank,benchmark)
        if tuned is None:
            labels.append(dict(**meta,status=reason,engine="none",scope="none"))
        else:
            old, status=_strat_context(rows,pits,sid,event=event)
            if old is None:
                raise ValueError("El contraste requiere un corte idéntico")
            old.update(event=event, audit=True, window=extra)
            tuned["window"]=extra
            if sid==10006:
                plans=_strat_simulation(tuned)
            risk=tuned["risk"]
            total=risk["delay"].sum(axis=1)
            no_shock=dict(tuned,risk=dict(risk,delay=np.zeros_like(risk["delay"])),version="pace_only")
            if old["cut"]!=tuned["cut"] or set(old["field"])!=set(tuned["field"]):
                raise ValueError("La calibración cambió la población")
            meta.update(cutoff_us=tuned["cut"])
            # Abrir las etiquetas solo para contrastar pronósticos y planes declarados.
            for name,ctx in (("v1",old),("pace",no_shock),("v2",tuned)):
                trial=_strat_validation(data,ctx)
                if trial["evaluation_status"]!="conditional_actions":
                    if name=="v1":
                        labels.append(dict(**meta,status=trial["evaluation_status"],engine="none",scope="none"))
                        break
                    raise ValueError("Falta una pareja de contraste")
                for prior in (True,False):
                    labels.append(dict(**meta,engine=name,scope="forecast" if prior else "observed",status="scored",
                                  penalty_s=ctx["field"][_STRAT_TARGET].get("penalty_s",0.),
                                  pit_loss_s=ctx["pit_loss"],delay_chance=float((total>0).mean()) if name=="v2" else 0.,
                                  delay_mean_s=float(total.mean()) if name=="v2" else 0.,
                                  track_sd_s=float(risk["track_sd"]) if name!="v1" else .12,
                                  **_cal_score(trial,prior)))
            if not extra:
                # Pronósticos nuevos al llegar datos, comparables con el cruce objetivo original.
                for lap in (30,40):
                    later, reason = _cal_prepare(rows,pits,control,sid,event,bank,benchmark,decision=lap)
                    row=dict(session_key=sid,season=year,race_id=race,cut_lap=lap,end_lap=event[2],status=reason)
                    if later is not None:
                        row.update(_cal_update(rows,later))
                    updates.append(row)
        # Un GP cerrado solo se ofrece a los posteriores. Nunca se incluyen carreras del bloque final.
        if session.end_us<_CAL_FREEZE and len(rows)>0 and not control.empty:
            profile=_cal_profile(rows,control)
            if profile is not None:
                finished.append((int(session.end_us),sid,profile))
    if plans is None:
        raise ValueError("Falta el duelo de referencia")
    scores=pd.DataFrame(labels)
    for col in ("cutoff_us",):
        scores[col]=scores[col].astype("Int64")
    for col in ("covered","position_covered","gap_covered"):
        scores[col]=scores[col].astype("boolean") if col in scores else pd.Series(pd.NA,index=scores.index,dtype="boolean")
    if scores.duplicated(["session_key","engine","scope"]).any():
        raise ValueError("Evaluación repetida")
    clocks=pd.DataFrame(updates)
    if len(clocks):
        clocks["cutoff_us"]=pd.array(clocks.get("cutoff_us",pd.Series([None]*len(clocks))),dtype="Int64")
        clocks["covered"]=pd.array(clocks.get("covered",pd.Series([None]*len(clocks))),dtype="boolean")
    return {"StrategyUpdates":clocks,"StrategyRisk":scores,"StrategyRiskMetrics":_cal_aggregate(scores),"StrategyRiskPlans":plans}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Estados de carrera. Cada suspensión tiene su propio reloj. Solo perfiles de GP cerrados."""
import numpy as np
import pandas as pd


def _v3_segments(control):
    """No cerrar con ENDING, IN THIS LAP ni TRACK CLEAR bajo una roja."""
    records=[]
    state=None
    chain=0
    for row in control.sort_values(["event_us","sequence_number"]).itertuples():
        msg=str(row.message).upper().strip()
        end=msg=="CHEQUERED FLAG"
        kind={"VSC DEPLOYED":"vsc","VIRTUAL SAFETY CAR DEPLOYED":"vsc","SAFETY CAR DEPLOYED":"sc",
              "RED FLAG - RACE SUSPENDED":"red"}.get(msg)
        clear=msg in ("SESSION RESUMED","SESSION STARTED","RACE RESUMED") or (
            msg=="TRACK CLEAR" and state is not None and state["regime"]!="red")
        if state and state["regime"]=="red" and not (clear or end):
            continue
        if kind and state and kind==state["regime"]:
            continue
        if state and (kind or end or clear):
            dt=(int(row.event_us)-state["onset_us"])/1e6
            if dt>0:
                records.append(dict(**state,stop_us=int(row.event_us),seconds=dt,
                               ending="finish" if end else ("transition" if kind else "clear")))
            state=None
        elif kind and state is None:
            chain+=1
        if end:break
        if kind:
            if pd.isna(row.lap_number):raise ValueError("Incidente sin vuelta")
            state=dict(regime=kind,chain_id=chain,onset_us=int(row.event_us),onset_lap=int(row.lap_number))
    if state:
        raise ValueError("Falta el cierre del último incidente")
    return records

def _v3_profile(rows, events):
    """Se calcula una pérdida de tiempo por solape. Las pausas no se suman otra vez como vuelta lenta."""
    if rows.rainfall.eq(True).any() or rows.lap_number.max()<31:return None
    running=rows.loc[rows.lap_duration_s.gt(0)&rows.start_us.gt(0)&rows.lap_number.gt(1)
                  & rows.is_pit_in_lap.eq(False)&rows.is_pit_out_lap.eq(False)]
    green=running.loc[running.neutralized_at_start.eq(False)&running.caution_during_lap.eq(False)
                      &running.rainfall.eq(False)&running.lap_duration_s.between(45,165)]
    if len(green)<100:return None
    base=float(green.lap_duration_s.median())
    series=green.groupby("driver_number").lap_duration_s.median()
    rates=running.driver_number.map(series).fillna(base).to_numpy(float)
    a=running.start_us.to_numpy(float)
    duration=running.lap_duration_s.to_numpy(float)
    b=a+duration*1e6
    delay=np.clip(1-rates/duration,0,.65)
    profile=[]
    for ev in events:
        if ev["regime"]=="red":
            loss=ev["seconds"]
        else:
            overlap=np.maximum(0.,np.minimum(b,ev["stop_us"])-np.maximum(a,ev["onset_us"]))/1e6
            # Repartir el exceso de la vuelta en los tramos neutralizados. Ignorar vueltas de suspensión.
            eligible=(overlap>0)&(duration<2.5*rates)
            sample=running.loc[eligible,["driver_number"]].copy()
            sample["extra"]=(duration[eligible]-rates[eligible]).clip(0)
            # Prorratear si la vuelta abarca dos estados sucesivos.
            span=np.zeros_like(a)
            for other in events:
                if other["chain_id"]==ev["chain_id"]:
                    span+=np.maximum(0.,np.minimum(b,other["stop_us"])-np.maximum(a,other["onset_us"]))/1e6
            sample["extra"]*=overlap[eligible]/span[eligible]
            sample["span"]=overlap[eligible]
            by=sample.groupby("driver_number")[["extra","span"]].sum()
            # Una parada, una vuelta ausente o un abandono pueden ocultar parte de la orden.
            full=by.loc[by.span.ge(ev["seconds"]*.98)]
            partial=by.loc[by.span.ge(ev["seconds"]*.5)]
            if len(full)>=3:
                ratio=float(full.extra.median()/ev["seconds"])
            elif len(partial)>=3:
                ratio=float((partial.extra/partial.span).median())
            else:
                ratio=0.
            if not ratio>0:
                # Sin cronometraje suficiente, estimar a partir de las fracciones del mismo GP.
                mask=eligible & (delay>0)
                ratio=float(np.median(delay[mask])) if mask.any() else 0.
            loss=float(np.clip(ratio,0,.65))*ev["seconds"]
        profile.append(dict(**ev,loss_s=loss))
    return dict(length=int(rows.lap_number.max()),base=base,events=profile)

def _v3_duration(samples,elapsed=0.):
    # Distribución residual de episodios no censurados que han sobrevivido a la espera.
    eligible=np.array([s-elapsed for s in samples if s>elapsed],float)
    if not len(eligible):return 0,None,None,None
    lo,med,hi=np.quantile(eligible,[.05,.5,.95],method="inverted_cdf")
    return len(eligible),float(lo),float(med),float(hi)

def _v3_draw(ctx, profiles, known):
    """La cadena de un mismo GP conserva las transiciones y la correlación entre episodios."""
    sid=ctx["session_key"]
    lap=ctx["decision"]
    distance=ctx["distance"]
    rng=np.random.default_rng([_STRAT_SEED,int(sid),3,int(lap)])
    prior_sc=known.message.eq("SAFETY CAR DEPLOYED").any()
    weights=np.array([2. if any(e["regime"]=="sc" and e["onset_lap"]<=lap for e in p["events"])==prior_sc
                      else 1. for p in profiles])
    shape=(_STRAT_DRAWS,distance+1)
    delta=np.zeros(shape)
    regime=np.zeros(shape,dtype=np.int8)
    masks={k:np.zeros(_STRAT_DRAWS,bool) for k in ("vsc","sc","red")}
    pace=float(np.median([v["pace"] for v in ctx["field"].values()]))
    if profiles:
        selected=rng.choice(len(profiles),size=_STRAT_DRAWS,p=weights/weights.sum())
        randomized=rng.random(_STRAT_DRAWS)<.25
        for i,p in enumerate(profiles):
            ix=np.flatnonzero(selected==i)
            if not len(ix):continue
            steps=p["length"]
            shifts=rng.integers(steps,size=len(ix))*randomized[ix]
            # Conservar el inicio real en tres de cuatro sorteos. Una cadena ya iniciada queda fuera.
            starts={}
            for e in p["events"]:
                head=starts.setdefault(e["chain_id"],e["onset_lap"])
                first=1+(head-1+shifts)%steps
                onset=first+e["onset_lap"]-head
                active=(first>lap)&(onset<=distance)
                if not active.any():continue
                kind=e["regime"]
                ids=ix[active]
                masks[kind][ids]=True
                is_red=kind=="red"
                loss=e["loss_s"] if is_red else e["loss_s"]*pace/p["base"]
                count=1 if is_red else max(1,round((e["seconds"]-e["loss_s"])/p["base"]))
                for j in range(count):
                    col=onset[active]+j
                    ok=col<=distance
                    addr=(ids[ok],col[ok])
                    delta[addr]+=loss/count
                    regime[addr]=np.maximum(regime[addr],{"vsc":1,"sc":2,"red":3}[kind])
    risk=dict(ctx["risk"],delay=delta,regime=regime)
    info=dict(p_vsc=float(masks["vsc"].mean()),p_sc=float(masks["sc"].mean()),
              p_red=float(masks["red"].mean()),mean_delay_s=float(delta.sum(1).mean()),
              p_incident=float(np.logical_or.reduce(list(masks.values())).mean()))
    return risk,info

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Tráfico v3. Diferencia local de ritmo frente a vueltas en aire más libre."""
import numpy as np
import pandas as pd


def _v3_traffic_exposure(rows):
    """El intervalo cero del líder indica aire libre. Un dato ausente sigue ausente."""
    gap = rows.interval_s
    pos = rows.position_at_start
    recent = rows.interval_age_s.between(0, 10) & rows.start_us.gt(0)
    if "gap_review" in rows:
        recent = recent & rows.gap_review.eq(False)
    valid = recent & gap.gt(0) & gap.le(120) & pos.gt(1)
    leader = recent & pos.eq(1) & gap.eq(0)
    return gap.le(1.5).astype(float).where(valid.fillna(False)).mask(leader.fillna(False), 0.)


def _v3_traffic_profile(data, sid):
    """Resumen de un GP ya terminado. El llamador delimita los GP previos al corte."""
    laps = data["laps"]
    keys = ["driver_number", "stint_number", "compound"]
    fields = {"session_key", "lap_number", "start_us", "lap_duration_s", "pace_ok",
              "tyre_age_at_lap_start", "is_pit_in_lap", "is_pit_out_lap", "neutralized_at_start",
              "caution_during_lap", "rainfall", "interval_age_s", "interval_s", "position_at_start", *keys}
    profile = dict(session_key=int(sid), n=0, n_triplets=0, raw_s=0.)
    if not fields.issubset(laps.columns):
        return profile
    x = laps.loc[laps.session_key.eq(sid)].copy()
    eligible = (x.pace_ok.eq(True) & x.lap_number.gt(3) & x.tyre_age_at_lap_start.ge(2)
                & x.compound.isin(["HARD", "MEDIUM", "SOFT"]) & x.stint_number.notna()
                & x.is_pit_in_lap.eq(False) & x.is_pit_out_lap.eq(False) & x.rainfall.eq(False)
                & x.neutralized_at_start.eq(False) & x.caution_during_lap.eq(False)
                & x.lap_duration_s.gt(0) & x.start_us.gt(0))
    x = x.loc[eligible].sort_values(["driver_number","lap_number"]).copy()
    if x.empty:
        return profile
    if x.duplicated(["driver_number","lap_number"]).any():
        raise ValueError("Vuelta repetida en la referencia de tráfico")
    # Quitar el cambio de ritmo común, incluidas pequeñas variaciones de pista.
    field = x.groupby("lap_number").lap_duration_s
    x["residual"] = x.lap_duration_s - field.transform("median")
    x = x.loc[field.transform("size").ge(6) & x.residual.abs().le(4.)].copy()
    if x.empty:
        return profile
    # La comparación histórica excluye al líder y exige igual posición en los tres puntos.
    x["near"] = _v3_traffic_exposure(x).where(x.position_at_start.gt(1))
    order = x.groupby(keys, sort=False)
    matches = []
    for lag in (2, 3, 4):
        # Dos extremos equidistantes en la misma tanda eliminan la tendencia lineal
        # de desgaste y combustible. Sin saltos por boxes, amarillas o datos ausentes.
        valid = x.near.notna()
        sides = []
        for offset in (lag, -lag):
            other = order[["near", "residual", "lap_number", "position_at_start"]].shift(offset)
            valid &= ((x.lap_number-other.lap_number).eq(offset)
                      & other.position_at_start.eq(x.position_at_start)
                      & other.near.eq(1.-x.near))
            sides.append(other.residual)
        effect = (2*x.near-1.)*(x.residual-(sides[0]+sides[1])/2)
        matches.append(x.loc[valid,keys].assign(effect=effect[valid]))
    combined = pd.concat(matches, ignore_index=True)
    if not combined.empty:
        stints = combined.groupby(keys).effect.median()
        profile.update(n=int(len(stints)), n_triplets=int(len(combined)), raw_s=float(stints.median()))
    return profile


def _v3_traffic_fit(profiles):
    """Mediana entre carreras, con contracción a cero y respaldo sin efecto."""
    rows = [p for p in profiles if p and p["n"] >= 5 and np.isfinite(p["raw_s"])]
    if len({p["session_key"] for p in rows}) != len(rows):
        raise ValueError("GP duplicado en la calibración de tráfico")
    n_gp = len(rows)
    raw = float(np.median([p["raw_s"] for p in rows])) if rows else 0.
    # Tres carreras virtuales sin coste. Una asociación negativa no justifica una bonificación.
    cost = float(np.clip(raw*n_gp/(n_gp+3), 0., .35)) if n_gp >= 3 else 0.
    return dict(cost_s=cost, n=sum(p["n"] for p in rows), n_gp=n_gp,
                n_triplets=sum(p["n_triplets"] for p in rows), raw_s=raw)


def _v3_traffic_current(data, sid, ctx):
    """Exposición que el ritmo reciente del piloto ya incorpora, sin resultados posteriores."""
    laps = data["laps"]
    cut = int(ctx["cut"])
    result = {int(n):0. for n in ctx["field"]}
    fields = {"session_key", "lap_number", "driver_number", "start_us", "available_at",
              "lap_duration_s", "compound", "tyre_age_at_lap_start", "rainfall", "neutralized_at_start",
              "interval_s", "position_at_start", "interval_age_s"}
    if not fields.issubset(laps.columns):
        return result
    x = laps.loc[laps.session_key.eq(sid) & laps.driver_number.isin(result)].copy()
    known = pd.to_datetime(x.available_at, utc=True, errors="coerce", format="mixed").dt.as_unit("us").astype("int64")
    cross = x.start_us+(x.lap_duration_s*1e6).round()
    # No consultar pace_ok, banderas finales, anuncios posteriores ni paradas reconstruidas.
    visible = ((known>0) & (known<cut) & x.start_us.gt(0) & cross.lt(cut)
               & x.lap_duration_s.gt(0) & x.lap_number.gt(1) & x.tyre_age_at_lap_start.ge(1)
               & x.compound.isin(["HARD", "MEDIUM", "SOFT"])
               & x.neutralized_at_start.eq(False) & x.rainfall.eq(False))
    x = x.loc[visible].sort_values(["driver_number","lap_number"])
    if x.empty:
        return result
    if x.duplicated(["driver_number","lap_number"]).any():
        raise ValueError("Vuelta repetida antes del corte de tráfico")
    typical = x.groupby("driver_number").lap_duration_s.transform("median")
    x = x.loc[x.lap_duration_s.between(.90*typical, 1.10*typical)].groupby("driver_number").tail(6)
    exposure = _v3_traffic_exposure(x).groupby(x.driver_number).agg(["count","mean"])
    result.update({int(k):float(row["mean"]) for k,row in exposure.iterrows() if row["count"]>=3})
    return result

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Ajuste experimental de desgaste relativo. La unidad de evidencia es un GP por piloto y compuesto."""
import numpy as np
import pandas as pd


_V3_WEAR_BASE = {"HARD": .022, "MEDIUM": .02725, "SOFT": .04525}


def _v3_wear_profile(data, sid):
    """Solo para un GP cerrado. Diferencia a seis vueltas respecto al pelotón en las mismas vueltas."""
    sessions = data["sessions"]
    race = sessions.loc[sessions.session_key.eq(sid)]
    if len(race) != 1 or pd.isna(race.end_us.iloc[0]):
        return None
    laps = data["laps"]
    g = laps.loc[laps.session_key.eq(sid)]
    if "person_id" not in g or g.empty:
        return None
    ok = (g.pace_ok.eq(True) & g.rainfall.eq(False) & g.compound.isin(_V3_WEAR_BASE)
          & g.tyre_age_at_lap_start.ge(2) & g.lap_duration_s.gt(0)
          & g.person_id.notna() & g.stint_number.notna() & g.start_us.gt(0))
    h = g.loc[ok, ["person_id","stint_number","compound","lap_number","tyre_age_at_lap_start",
                   "lap_duration_s","available_at","start_us"]].copy()
    h["known"] = _strat_us(h.available_at)
    h = h.loc[h.known.gt(0)]
    if h.empty:
        return None
    end = max(int(race.end_us.iloc[0]), int(h.known.max()),
              int((h.start_us+(h.lap_duration_s*1e6).round()).max()))
    q2 = float(np.clip(h.lap_duration_s.median()/95., .65, 1.35)**2)
    keys = ["person_id","stint_number","compound","lap_number","tyre_age_at_lap_start"]
    prev = h[keys+["lap_duration_s"]].copy()
    prev["lap_number"] += 6
    prev["tyre_age_at_lap_start"] += 6
    pairs = h.merge(prev, on=keys, suffixes=("","_before"), validate="one_to_one")
    # La referencia común cancela el cambio de combustible y el estado compartido de pista.
    pairs["res"] = ((pairs.lap_duration_s-pairs.lap_duration_s_before)/(6*q2)
                    - pairs.compound.map(_V3_WEAR_BASE))
    field = pairs.groupby("lap_number")["res"]
    pairs["residual"] = pairs.res - field.transform("median")
    stable = pairs.loc[field.transform("count").ge(6)]
    by = stable.groupby(["person_id","compound"]).residual.agg(["count","median"])
    # Una tanda larga no pesa más que un fin de semana independiente.
    samples = {k:float(np.clip(v["median"], -.04, .04)) for k,v in by.iterrows() if v["count"] >= 4}
    return dict(sid=int(sid), end_us=end, samples=samples)


def _v3_wear_visible(data, sid, ctx):
    rows = data["laps"]
    h = rows.loc[rows.session_key.eq(sid)]
    known = _strat_us(h.available_at)
    cut = ctx["cut"]
    cross = h.start_us + (h.lap_duration_s*1e6).round()
    return h.loc[(known>0)&(known<=cut)&h.start_us.lt(cut)&h.lap_duration_s.gt(0)
                 & cross.le(cut)].sort_values(["driver_number","lap_number"])


def _v3_wear_fit(profiles, data, sid, ctx):
    """Cambios aditivos en s/vuelta de edad. Se aplican solo a la identidad estable del piloto."""
    zero = {int(n):dict.fromkeys(_V3_WEAR_BASE, 0.) for n in ctx["field"]}
    race = data["sessions"].loc[data["sessions"].session_key.eq(sid)]
    if len(race) != 1 or pd.isna(race.start_us.iloc[0]):
        return zero
    start = min(int(race.start_us.iloc[0]),ctx["cut"])
    prior = {p["sid"]:p["samples"] for p in profiles if p is not None
             and p["sid"] != sid and 0 < p["end_us"] < start}
    if len(prior)<3:
        return zero
    prefix = _v3_wear_visible(data,sid,ctx)
    if "person_id" not in prefix:
        return zero
    for n, grp in prefix.groupby("driver_number"):
        if n not in zero or grp.person_id.nunique() != 1:
            continue
        person = grp.person_id.dropna().iloc[0]
        state = ctx["field"][n]
        q2 = state.get("fuel", -.055)/(-.055)
        for c in _V3_WEAR_BASE:
            samples = [s[person,c] for s in prior.values() if (person,c) in s]
            if len(samples)<3:
                continue
            # Mediana, contracción a la referencia de v2 y tope normalizado de 6 ms.
            shrink = len(samples)/(len(samples)+12.)
            zero[int(n)][c] = float(np.clip(np.median(samples)*shrink, -.006, .006)*q2)
    return zero


def _v3_wear_apply(data, sid, ctx, adjustments):
    """Copia el escenario y recalcula el nivel de ritmo con la misma ventana que v2."""
    field = {n:dict(state) for n,state in ctx["field"].items()}
    if not any(any(changes.values()) for changes in adjustments.values()):
        return dict(ctx, field=field)
    cut = ctx["cut"]
    decision = ctx.get("decision",18)
    p = data["pits"]
    stops = {}
    if not p.empty:
        p = p.loc[p.session_key.eq(sid)]
        known = _strat_us(p.available_at)
        p = p.loc[(known>0)&(known<=cut)&p.event_us.le(cut)]
        stops = p.groupby("driver_number").lap_number.apply(set).to_dict()
    for n,h in _v3_wear_visible(data,sid,ctx).groupby("driver_number"):
        if n not in field or not any(adjustments.get(n,{}).values()):
            continue
        state = field[n]
        pit = set(stops.get(n,()))
        change = h.stint_number.diff().fillna(0).ne(0) & h.lap_number.diff().eq(1)
        pit.update(int(lap)-1 for lap in h.loc[change,"lap_number"])
        run = h.loc[h.lap_number.gt(1)&~h.lap_number.isin(pit)&~(h.lap_number-1).isin(pit)
                    & h.neutralized_at_start.eq(False)&h.rainfall.eq(False)]
        if decision>18:
            center = run.lap_duration_s.median()
            run = run.loc[run.lap_duration_s.between(.9*center, 1.1*center)]
        recent = run.dropna(subset=["tyre_age_at_lap_start"]).tail(6)
        if len(recent)<3:
            continue
        tyres = {c:(offset,slope+adjustments[n].get(c,0.)) for c,(offset,slope) in state["tyres"].items()}
        def base(effects):
            return np.median([r.lap_duration_s-state["fuel"]*(r.lap_number-decision)
                              -effects[r.compound][0]-effects[r.compound][1]*r.tyre_age_at_lap_start
                              for r in recent.itertuples()])
        state["pace"] += float(base(tyres)-base(state["tyres"]))
        state["tyres"] = tyres
    return dict(ctx, field=field)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Comparación cronológica de estrategia. Las etiquetas se mantienen separadas del motor."""
import numpy as np
import pandas as pd


def _v3_prior(archive,session):
    limit=min(int(session.start_us),_CAL_FREEZE)
    return [p for p in archive if p["end"]<limit and p["sid"]!=session.session_key]

def _v3_archive(data,session,rows,events,control):
    sid=int(session.session_key)
    end=max(int(session.end_us),int((rows.start_us+1e6*rows.lap_duration_s).max()),
            int(control.event_us.max()),int(_strat_us(rows.available_at).max()),
            int(_strat_us(control.available_at).max()))
    return dict(sid=sid,end=end,profile=_v3_profile(rows,events),v2=_cal_profile(rows,control),
                wear=_v3_wear_profile(data,sid),traffic=_v3_traffic_profile(data,sid))

def _v3_contexts(data,session,prior,benchmark,lap=18):
    sid=int(session.session_key)
    event=_STRAT_EVENTS.get(sid,(int(session.season),int(session.race_id),48,22.))
    control=data["control"].loc[data["control"].session_key.eq(sid)]
    base,reason=_cal_prepare(data["laps"],data["pits"],control,sid,event,[],benchmark,decision=lap)
    if base is None:return None,reason
    known=_cal_known(control,base["cut"])
    profiles=[p["profile"] for p in prior if p["profile"] is not None]
    risk,info=_v3_draw(base,profiles,known)
    exposure=_v3_traffic_current(data,sid,base)
    fit=_v3_traffic_fit([p["traffic"] for p in prior])
    wear=_v3_wear_fit([p["wear"] for p in prior],data,sid,base)
    first=dict(base,risk=risk,version="strategy-3",window=sid not in _STRAT_EVENTS,flow=bool(profiles),
               traffic_cost=0.,exposure=exposure)
    second=dict(first,traffic_cost=fit["cost_s"])
    full=_v3_wear_apply(data,sid,second,wear)
    info.update(cutoff_us=base["cut"],history_gp=len(prior),dry_gp=len(profiles),
                prior_sessions=",".join(str(p["sid"]) for p in prior),traffic_cost_s=fit["cost_s"],
                traffic_gp=fit["n_gp"],traffic_n=fit["n"],exposure=exposure[63],
                wear_hard=wear[63]["HARD"],wear_medium=wear[63]["MEDIUM"],wear_soft=wear[63]["SOFT"])
    return dict(incidents=first,traffic=second,v3=full),info

def _v3_episode_scores(meta,prior,events,dry):
    samples=[e for p in prior if p["profile"] for e in p["profile"]["events"] if e["ending"]!="finish"]
    out=[]
    for i,ev in enumerate(events):
        durations=[e["seconds"] for e in samples if e["regime"]==ev["regime"]]
        row=dict(**meta,**ev,segment_no=i+1,dry_gp=bool(dry))
        for elapsed in (0,60):
            if ev["seconds"]<=elapsed:continue
            n,lo,med,hi=_v3_duration(durations,elapsed)
            label=ev["ending"]!="finish"
            out.append(dict(**row,elapsed_s=elapsed,available_us=ev["onset_us"]+elapsed*1000000,
                    n_prior=n,p05_left_s=lo,median_left_s=med,p95_left_s=hi,
                    actual_left_s=ev["seconds"]-elapsed if label else None,
                    error_s=med-(ev["seconds"]-elapsed) if n and label else None))
    return out

def strategy_v3_analysis(data,benchmark,baseline):
    """La tabla v2 se lee como control histórico. Las señales de los casos siguientes se aíslan por fecha."""
    cases,archive,updates,episodes=[],[],[],[]
    plans=None
    for race in data["sessions"].sort_values(["start_us","session_key"]).itertuples():
        sid=int(race.session_key)
        rows=data["laps"].loc[data["laps"].session_key.eq(sid)]
        control=data["control"].loc[data["control"].session_key.eq(sid)]
        prior=_v3_prior(archive,race)
        meta=dict(session_key=sid,season=int(race.season),race_id=int(race.race_id),gp_slug=str(rows.gp_slug.iloc[0]))
        design="finish" if sid in _STRAT_EVENTS else "v48"
        params=dict(**meta,design=design,frozen=bool(race.start_us>=_CAL_FREEZE),cut_lap=18,
                    end_lap=_STRAT_EVENTS[sid][2] if design=="finish" else 48)
        contexts,info=_v3_contexts(data,race,prior,benchmark)
        if contexts is None:
            cases.append(dict(**params,status=info,engine="none",scope="none"))
        else:
            if sid==10006:plans=_strat_simulation(contexts["v3"])
            for engine,ctx in contexts.items():
                trial=_strat_validation(data,ctx)
                if trial["evaluation_status"]!="conditional_actions":
                    if engine!="incidents":raise ValueError("Cambió la muestra del duelo")
                    cases.append(dict(**params,**info,status=trial["evaluation_status"],engine="none",scope="none"))
                    break
                for forecast in (True,False):
                    cases.append(dict(**params,**info,engine=engine,status="scored",
                                 scope="forecast" if forecast else "observed",**_cal_score(trial,forecast)))
            if cases[-1]["status"]=="scored":
                for cut in (30,40):
                    new,features=_v3_contexts(data,race,prior,benchmark,lap=cut)
                    state=dict(**meta,design=design,cut_lap=cut,end_lap=params["end_lap"])
                    if new:
                        current=new["v3"]
                        state.update(_cal_update(rows,current))
                        bank=[(p["sid"],p["v2"]) for p in prior if p["v2"] is not None]
                        ref,why=_cal_prepare(rows,data["pits"],control,sid,current["event"],bank,benchmark,decision=cut)
                        if ref is None or ref["cut"]!=current["cut"]:
                            raise ValueError("Cambio en el reloj de la actualización")
                        baseline_row=_cal_update(rows,ref)
                        if state["status"]!=baseline_row["status"] or state.get("actual_s")!=baseline_row.get("actual_s"):
                            raise ValueError("Cambio de meta")
                        for key in ("estimate_s","median_s","error_s","interval_score_s","covered","p05_s","p95_s"):
                            state["v2_"+key]=baseline_row.get(key)
                    else:
                        state["status"]=features
                    updates.append(state)
        # Todo lo que sigue es evaluación posterior o historia para carreras siguientes.
        events=_v3_segments(control)
        episodes.extend(_v3_episode_scores(meta,prior,events,not rows.rainfall.eq(True).any()))
        if race.start_us<_CAL_FREEZE:
            archive.append(_v3_archive(data,race,rows,events,control))
    scores=pd.DataFrame(cases)
    if plans is None or scores.duplicated(["session_key","engine","scope"]).any():
        raise ValueError("Revisar el caso de referencia o las claves de estrategia")
    for k in ("covered","gap_covered","position_covered"):scores[k]=scores[k].astype("boolean")
    for k in ("cutoff_us","history_gp","dry_gp","traffic_gp","traffic_n"):scores[k]=scores[k].astype("Int64")
    comp=baseline[baseline.engine.eq("v2") & baseline.status.eq("scored")]
    scored=scores.loc[scores.status.eq("scored")]
    for engine in ("incidents","traffic","v3"):
        g=scored.loc[scored.engine.eq(engine)]
        paired=g.merge(comp,on=["session_key","scope"],validate="one_to_one",suffixes=("_a","_b"))
        if (len(g)!=len(comp) or len(g)!=len(paired) or
            any(not paired[k+"_a"].eq(paired[k+"_b"]).all() for k in
                ("cutoff_us","actual_s","plan","rival_plan","end_lap","design"))):
            raise ValueError("El contraste de estrategia debe conservar planes, cortes y objetivos")
    combined=pd.concat([comp,scored],ignore_index=True)
    summary=_cal_aggregate(combined)
    # Las nuevas sesiones no se mezclan con los grupos usados durante el desarrollo.
    future=set(data["sessions"].loc[data["sessions"].start_us.ge(1797552000000000),"session_key"])
    if future:
        held=combined.loc[combined.session_key.isin(future)]
        summary=_cal_aggregate(combined.loc[~combined.session_key.isin(future)])
        if len(held):
            extra=_cal_aggregate(held.assign(design="v48",frozen=False))
            extra["cohort"]="prospective"
            summary=pd.concat([summary,extra],ignore_index=True)
    clocks=pd.DataFrame(updates)
    if len(clocks):
        clocks["cutoff_us"]=clocks.cutoff_us.astype("Int64")
        clocks["covered"]=clocks.covered.astype("boolean")
        clocks["v2_covered"]=clocks.v2_covered.astype("boolean")
    return dict(StrategyEpisodes=pd.DataFrame(episodes),StrategyForecast=scores,
                StrategyComparison=summary,StrategyForecastUpdates=clocks,StrategyForecastPlans=plans)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Pérdida neta de boxes y dispersión del servicio para ventanas de parada."""
import numpy as np
import pandas as pd


def _pw_service(pit_loss, benchmark, session, history_ids, visible_losses):
    """Solo GP cerrados indicados por el llamador y pérdidas ya visibles de este GP."""
    sid = int(session.session_key)
    season = int(session.season)
    circuit = getattr(session, "gp_slug", None)
    allowed = {int(k) for k in history_ids} - {sid}
    dry = ("SOFT", "MEDIUM", "HARD")
    prior, n_prior, sigma = 22., 0, 1.2
    same, pooled = [], []
    if allowed and not pit_loss.empty:
        # El status ESTIMATED usa también vueltas posteriores a la salida.
        # Por eso se excluye toda la carrera actual antes de consultar cualquier valor.
        g = pit_loss.loc[pit_loss.session_key.isin(allowed)]
        g = g.loc[g.season.le(season) & g.track_state.eq("GREEN") & g.rain.eq("DRY")
                  & g.from_compound.isin(dry) & g.to_compound.isin(dry)]
        if g.duplicated(["session_key", "driver_number", "lap_number"]).any():
            raise ValueError("Parada duplicada en la referencia de boxes")
        normal = g.stop_duration_s.between(1., 8.)
        # El coste de una sanción conocida se incorpora aparte del servicio ordinario.
        losses = g.loc[g.status.eq("ESTIMATED") & g.net_loss_s.between(10., 40.)
                       & (normal | g.stop_duration_s.isna())]
        for key, group in losses.groupby("session_key"):
            if len(group) < 4:
                continue
            point = (int(key), len(group), float(group.net_loss_s.median()))
            pooled.append(point)
            if circuit and group.gp_slug.eq(circuit).all():
                same.append(point)
        # Solo varía el tiempo detenido. El ritmo de entrada y salida se simula por separado.
        service = g.loc[normal].sort_values(["session_key", "driver_number", "lap_number"])
        if not service.empty:
            groups = service.groupby("session_key").stop_duration_s
            resid = (service.stop_duration_s - groups.transform("median"))[groups.transform("size").ge(5)]
            resid = resid.clip(-2., 2.).to_numpy(dtype=float)
            if len(resid):
                variance = (20*1.2**2 + float(np.sum((resid-resid.mean())**2))) / (20+len(resid))
                sigma = float(np.clip(np.sqrt(variance), .45, 1.2))

    # El histórico independiente de Suzuka contiene las ediciones de 2023 y 2024.
    if circuit == "japan" and not benchmark.empty:
        hist = benchmark.loc[benchmark.gp_slug.eq(circuit) & benchmark.season.lt(season)
                             & benchmark.session_key.isin([9173, 9496])
                             & ~benchmark.session_key.isin(allowed | {sid})
                             & benchmark.n_eligible.ge(4) & benchmark.median_net_loss_s.between(10., 40.)]
        if hist.session_key.duplicated().any():
            raise ValueError("Referencia histórica de boxes duplicada")
        same.extend((int(r.session_key), int(r.n_eligible), float(r.median_net_loss_s))
                    for r in hist.itertuples())

    if same or pooled:
        points = same or pooled
        n_prior = sum(n for _, n, _ in points)
        center = float(np.median([value for _, _, value in points]))
        # Evitar extrapolar una pista aislada al resto del calendario.
        prior = center if same else (3*prior + len(points)*center)/(3+len(points))

    visible = pd.Series(list(visible_losses), dtype="float64")
    visible = visible.loc[visible.between(10., 40.)]
    if len(visible):
        prior = (4*prior + len(visible)*float(visible.median()))/(4+len(visible))
    return dict(pit_s=float(prior), sigma_s=sigma, n_prior=int(n_prior), n_visible=len(visible))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Calibración temporal del ritmo tras la parada y de la dispersión de entrada y salida."""
import numpy as np
import pandas as pd


def _pc_stops(laps,stops):
    """Una observación por parada. Comparación de las tres vueltas previas con dos bloques en pista."""
    clean=laps.loc[laps.rainfall.eq(False)&laps.neutralized_at_start.eq(False)
                   &laps.caution_during_lap.eq(False)&laps.compound.isin(_STRAT_TYRES)
                   &laps.lap_duration_s.gt(0)&laps.start_us.gt(0)&laps.tyre_age_at_lap_start.ge(0)
                   &laps.lap_number.gt(1)&laps.is_pit_in_lap.eq(False)&laps.is_pit_out_lap.eq(False)]
    lookup={(int(v.driver_number),int(v.lap_number)):v for v in clean.itertuples()}
    green=laps.loc[laps.rainfall.eq(False)&laps.neutralized_at_start.eq(False)
                   &laps.caution_during_lap.eq(False)&laps.compound.isin(_STRAT_TYRES)]
    safe=set(zip(green.driver_number,green.lap_number))
    samples=[]
    for r in stops.itertuples():
        n,k=int(r.driver_number),int(r.lap_number)
        if (n,k) not in safe or (n,k+1) not in safe:continue
        pre=[lookup.get((n,k-d)) for d in (3,2,1)]
        if any(z is None for z in pre) or len({z.stint_number for z in pre})!=1:continue
        speed=float(np.median([z.lap_duration_s for z in pre]))
        scale=np.clip(speed/95.,.65,1.35)
        def residual(z):
            base,slope=_STRAT_TYRES[z.compound]
            return (z.lap_duration_s-_STRAT_FUEL*scale**2*(z.lap_number-k)
                    -.25*base*scale-(.75*.022+.25*slope)*scale**2*z.tyre_age_at_lap_start)
        center=np.median([residual(z) for z in pre])
        gains=[]
        seq=None
        for j in range(2,8):
            z=lookup.get((n,k+j))
            if z is None or z.stint_number==pre[-1].stint_number or not .9*speed<=z.lap_duration_s<=1.1*speed:break
            if j==2:seq=z.stint_number
            if seq!=z.stint_number:break
            gains.append(center-residual(z))
        if len(gains)<3:continue
        samples.append((np.median(gains[:3]),np.median(gains[3:]) if len(gains)==6 else np.nan,
                        pre[-1].track_temperature_c))
    return pd.DataFrame(samples,columns=["fresh","tail","temp"])

def _pc_profiles(data,loss,latest=_CAL_FREEZE):
    """Los límites se aplican al perfil completo de cada GP, nunca por número de sesión."""
    profiles=[]
    for session in data["sessions"].sort_values(["start_us","session_key"]).itertuples():
        if not 0<session.end_us<min(latest,_CAL_FREEZE):continue
        sid=int(session.session_key)
        laps,pits,control=[data[k].loc[data[k].session_key.eq(sid)] for k in ("laps","pits","control")]
        if laps.empty or pits.empty:continue
        stamp=[int(session.end_us)]
        for t in (laps,pits,control):
            if len(t):
                known=_strat_us(t.available_at)
                if (known<=0).any():
                    stamp.append(_CAL_FREEZE)
                    break
                stamp.append(int(known.max()))
                if t.event_us.notna().any():stamp.append(int(t.event_us.max()))
        crosses=laps.start_us+(laps.lap_duration_s*1e6).round()
        if not crosses.notna().any():continue
        end=max(stamp+[int(crosses.max())])
        if end>=min(latest,_CAL_FREEZE):continue
        z=_pc_stops(laps,pits)
        h=loss.loc[loss.session_key.eq(sid)&loss.status.eq("ESTIMATED")&loss.net_loss_s.between(10,40)
                   &loss.track_state.eq("GREEN")&loss.rain.eq("DRY")&loss.from_compound.isin(_STRAT_TYRES)
                   &loss.to_compound.isin(_STRAT_TYRES),"net_loss_s"]
        if len(z)<4 and len(h)<4:continue
        profiles.append(dict(sid=sid,end=end,n=len(z),n_loss=len(h),
            fresh=float(z.fresh.median()) if len(z)>=4 else np.nan,
            tail=float(z["tail"].median()) if z["tail"].count()>=4 else np.nan,
            temp=float(z.temp.median()) if z.temp.count()>=4 else np.nan,
            spread=1.4826*float((h-h.median()).abs().median()) if len(h)>=4 else np.nan))
    return profiles

def _pc_fit(profiles,session,ctx,temp):
    """Regularizar la banda térmica hacia la mediana de todos los GP admisibles."""
    end=min(int(session.start_us),int(ctx["cut"]),_CAL_FREEZE)
    h=[v for v in profiles if v["sid"]!=ctx["session_key"] and 0<v["end"]<end]
    if len(set(v["sid"] for v in h))!=len(h):raise ValueError("Perfil duplicado")
    def band(v):
        return np.isfinite(temp) and np.isfinite(v["temp"]) and (v["temp"]>=40)==(temp>=40)
    def boost(key):
        rows=[v for v in h if np.isfinite(v[key])]
        if not rows:return 0.
        total=float(np.median([v[key] for v in rows]))
        same=[v[key] for v in rows if band(v)]
        # Una observación por GP. Con muestra reducida, tres GP equivalentes al nivel global.
        local=float(np.median(same)) if same else total
        return float(np.clip((len(same)*local+3*total)/(len(same)+3),0.,2.))
    first=boost("fresh")
    tail=min(first,boost("tail"))
    spreads=[v["spread"] for v in h if np.isfinite(v["spread"])]
    base=float(ctx["service"]["sigma_s"])
    # Sustituir la dispersión del servicio por la de toda la transición. Nunca sumarlas.
    scale=base if not spreads else float(np.clip((np.median(spreads)*len(spreads)+3*base)/(len(spreads)+3),base,2.5))
    return dict(case_id=ctx["meta"]["case_id"],model_version="duel-2",
        training_limit_us=end,latest_train_us=max([v["end"] for v in h]+[0]),
        training_sessions=",".join(str(v["sid"]) for v in h) or "none",n_gp=len(h),
        n_stops=sum(v["n"] for v in h if np.isfinite(v["fresh"])),
        n_band=sum(int(band(v)) for v in h if np.isfinite(v["fresh"])),n_spread=len(spreads),
        track_c=temp,fresh_s=first,tail_s=tail,transition_sigma_s=scale)

def _pc_offsets(fit):
    """Solo vueltas lanzadas. La vuelta de salida ya está incluida en la pérdida de boxes."""
    age=np.arange(1,9)[None,:]-np.arange(1,8)[:,None]-1
    return fit["fresh_s"]*np.clip(age,0,3)+fit["tail_s"]*np.clip(age-3,0,3)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Escenarios de dos coches. Corte común, parada individual y dos horizontes emparejados."""
import itertools
import numpy as np
import pandas as pd


_PW_VERSION="duel-1"
_PW_HORIZON=8

def _pw_sessions(data):
    groups=data["laps"].groupby("session_key").gp_slug.first()
    return data["sessions"].assign(gp_slug=data["sessions"].session_key.map(groups)).sort_values(["start_us","session_key"])

def _pw_race(data,session,history,pit_loss,benchmark):
    sid=int(session.session_key)
    laps=data["laps"]
    g=laps.loc[laps.session_key.eq(sid)].sort_values(["driver_number","lap_number"]).copy()
    g["known_us"]=_strat_us(g.available_at)
    g["cross_us"]=g.start_us+(g.lap_duration_s*1e6).round()
    if g.duplicated(["driver_number","lap_number"]).any():raise ValueError("Vuelta repetida")
    def subset(name):
        t=data[name]
        return t.loc[t.session_key.eq(sid)].copy()
    subset_data=dict(laps=g,pits=subset("pits"),control=subset("control"),sessions=subset("sessions"))
    prior=[p for p in history if p["sid"]!=sid and p["end"]<min(session.start_us,_CAL_FREEZE)]
    return dict(data=subset_data,sid=sid,session=session,prior=prior,traffic=_v3_traffic_fit([p["traffic"] for p in prior]),
                pit_loss=pit_loss,benchmark=benchmark)

def _pw_archive(r):
    data=r["data"]
    g=data["laps"]
    c=data["control"]
    end=max([int(r["session"].end_us)]+[int(v) for v in (g.cross_us.max(),g.known_us.max(),
        c.event_us.max(),_strat_us(c.available_at).max() if len(c) else None) if pd.notna(v)])
    return dict(sid=r["sid"],end=end,wear=_v3_wear_profile(data,r["sid"]),traffic=_v3_traffic_profile(data,r["sid"]))

def _pw_crossings(rows,lap):
    g=rows.loc[rows.lap_number.eq(lap)&rows.start_us.gt(0)&rows.lap_duration_s.gt(0)&rows.known_us.gt(0)]
    return {int(x.driver_number):x for x in g.itertuples()}

def _pw_next(compound):
    return "MEDIUM" if compound=="HARD" else "HARD"

def _pw_prefix(r,decision,a,b,ca,cb):
    """Los compuestos y la vuelta se declaran como hipótesis. Ningún dato de la vuelta de entrada es necesario."""
    if a==b or decision<1 or ca not in _STRAT_TYRES or cb not in _STRAT_TYRES:
        return None,"invalid_plan"
    data=r["data"]
    g=data["laps"]
    sid=r["sid"]
    pair=_pw_crossings(g,decision)
    if not {a,b}.issubset(pair):return None,"missing_clock"
    x,y=pair[a],pair[b]
    if x.team==y.team:return None,"same_team"
    if x.cross_us==y.cross_us:return None,"tied_clock"
    cut=int(max(x.cross_us,y.cross_us,x.known_us,y.known_us))
    if cut-min(x.cross_us,y.cross_us)>30000000:return None,"stale_clock"
    if any(pd.isna(v.rainfall) or v.rainfall or v.compound not in _STRAT_TYRES for v in (x,y)):
        return None,"wet_or_unknown"
    if any(pd.isna(v.neutralized_at_start) or v.neutralized_at_start for v in (x,y)):
        return None,"neutralized"
    # La marca de PitEvent puede publicarse después del cruce. El ritmo se congela en el cruce.
    # A los 30 s solo se comprueba que ambos coches sigan disponibles para tomar la decisión.
    confirm=cut+30000000
    notices=data["pits"]
    if not notices.empty:
        seen=_strat_us(notices.available_at)
        recent=notices.loc[(seen>0)&(seen<=confirm)&notices.event_us.between(1,confirm)
                           &notices.driver_number.isin((a,b))&notices.lap_number.ge(decision)]
        if len(recent):return None,"already_in_pit"
    guard=_cal_known(data["control"],confirm)
    if len(guard.loc[guard.message.isin(["SAFETY CAR DEPLOYED","VSC DEPLOYED","VIRTUAL SAFETY CAR DEPLOYED",
               "RED FLAG - RACE SUSPENDED","CHEQUERED FLAG"]) & (guard.event_us.gt(cut)|(_strat_us(guard.available_at)>cut))]):
        return None,"control_at_confirmation"
    if _cal_messages(guard)[0]!="green":return None,"neutralized"
    known=_cal_known(data["control"],cut)
    flag,penalties=_cal_messages(known)
    if flag!="green":return None,"active_"+flag
    visible=g.loc[g.known_us.between(1,cut)&g.start_us.gt(0)&g.cross_us.le(cut)&g.lap_duration_s.gt(0)
                  &g.lap_number.le(decision)]
    stops=data["pits"]
    if not stops.empty:
        stamp=_strat_us(stops.available_at)
        stops=stops[(stamp>0)&(stamp<=cut)&stops.event_us.between(1,cut)]
    pit_laps={} if stops.empty else stops.groupby("driver_number").lap_number.apply(set).to_dict()
    field={}
    for n in (a,b):
        h=visible.loc[visible.driver_number.eq(n)]
        if h.empty or int(h.lap_number.iloc[-1])!=decision:return None,"missing_clock"
        # Nunca usar pace_ok, el resultado final o la marca futura de entrada en boxes.
        if not h.compound.isin(_STRAT_TYRES).all():return None,"wet_history"
        state,_=_strat_state(h,pit_laps.get(n,()),calibrated=True,decision=decision)
        if state is None:return None,"insufficient_pace"
        if state["pending"]:return None,"already_in_pit"
        state["penalty_s"]=float(penalties.get(n,0))
        field[n]=state
    # Solo pérdidas cuyo par entrada/salida y tres cruces previos son visibles.
    losses=[]
    for n,ps in pit_laps.items():
        available=visible.loc[visible.driver_number.eq(n)]
        for stop in ps:
            v=available[available.lap_number.between(stop-3,stop)]
            out=available[available.lap_number.eq(stop+1)]
            if len(v)!=4 or len(out)!=1 or any(k in ps for k in range(stop-4,stop)):continue
            if not (v.neutralized_at_start.eq(False).all() and v.rainfall.eq(False).all()
                    and out.neutralized_at_start.eq(False).all() and out.rainfall.eq(False).all()):continue
            losses.append(float(v.lap_duration_s.iloc[-1]+out.lap_duration_s.iloc[0]-2*v.lap_duration_s.iloc[:3].median()))
    ids=[p["sid"] for p in r["prior"]]
    service=_pw_service(r["pit_loss"],r["benchmark"],r["session"],ids,losses)
    ctx=dict(session_key=sid,decision=decision,cut=cut,field=field)
    wear=_v3_wear_fit([p["wear"] for p in r["prior"]],data,sid,ctx)
    ctx=_v3_wear_apply(data,sid,ctx,wear)
    exposure=_v3_traffic_current(data,sid,ctx)
    ctx.update(a=a,b=b,ca=ca,cb=cb,service=service,exposure=exposure,
               cost=r["traffic"]["cost_s"],gap=float(x.cross_us-y.cross_us)/1e6)
    # Proyectar sólo el tráfico local ya cronometrado. Mantener la marcha de terceros sin inventar paradas.
    pool=visible.loc[~visible.driver_number.isin([a,b])&visible.lap_number.ge(decision-5)
                     &visible.neutralized_at_start.eq(False)&visible.rainfall.eq(False)]
    others=[]
    typical=np.median([v["pace"] for v in ctx["field"].values()])
    for n,h in pool.groupby("driver_number"):
        z=h.iloc[-1]
        samples=h.loc[h.lap_duration_s.between(.90*typical,1.10*typical),"lap_duration_s"]
        if len(samples)>=3 and z.lap_number>=decision-1 and z.lap_number not in pit_laps.get(n,()):
            pace=float(samples.median())
            others.append(((z.cross_us-cut)/1e6+(decision-z.lap_number)*pace,pace))
    ctx["nearby"]=others
    ctx["meta"]=dict(case_id=f"{sid}-{decision}-{a}-{b}-{ca[0]}{cb[0]}",session_key=sid,
        season=int(r["session"].season),race_id=int(r["session"].race_id),gp_slug=str(x.gp_slug),
        cut_lap=decision,cutoff_us=cut,decision_us=confirm,driver_a=a,driver_b=b,code_a=str(x.driver_code),code_b=str(y.driver_code),
        name_a=str(x.driver_name),name_b=str(y.driver_name),from_a=x.compound,from_b=y.compound,to_a=ca,to_b=cb,
        age_a=field[a]["age"],age_b=field[b]["age"],initial_gap_s=ctx["gap"],history_count=len(ids),
        penalty_a_s=field[a]["penalty_s"],penalty_b_s=field[b]["penalty_s"],
        traffic_cost_s=ctx["cost"],nearby_count=len(others),draws=_STRAT_DRAWS,seed=_STRAT_SEED,
        model_version=_PW_VERSION,**service)
    return ctx,"ok"

def _pw_paths(ctx,n,compound):
    """Las siete decisiones comparten la misma ejecución de parada y los mismos errores de ritmo."""
    state=ctx["field"][n]
    rng=np.random.default_rng([_STRAT_SEED,ctx["session_key"],ctx["decision"],n,4])
    laps=np.arange(1,_PW_HORIZON+1)[None,:]
    stops=np.arange(1,_PW_HORIZON)[:,None]
    current=state["tyres"][state["compound"]]
    new=state["tyres"][compound]
    before=laps<=stops
    offset=np.where(before,current[0],new[0])
    drift=np.where(before,current[1]*(state["age"]+laps-1),new[1]*(laps-stops-1))
    sigma=state["sigma"]
    m=_STRAT_DRAWS
    base=(state["pace"]+rng.normal(0,max(.18,sigma*.55),(m,1))+state["fuel"]*laps
          +rng.normal(0,sigma,(m,_PW_HORIZON)))
    life=np.clip(rng.normal(1.,.18,(m,1,1)),.4,1.8)
    service=ctx["service"]
    loss=np.maximum(0.,service["pit_s"]+rng.normal(0,service["sigma_s"],(m,1,1)))+state["penalty_s"]
    # PitLoss ya contiene la entrada, el servicio, la salida y el calentamiento medio.
    loss_shape=.12*(laps==stops)+.88*(laps==stops+1)
    duration=base[:,None,:]+offset+life*drift+loss*loss_shape
    return (state["cross"]-ctx["cut"])/1e6+duration.cumsum(axis=2)

def _pw_grid(ctx,fit=None):
    n,m=ctx["a"],ctx["b"]
    if fit is not None:
        ctx=dict(ctx,service=dict(ctx["service"],sigma_s=fit["transition_sigma_s"]))
    a=_pw_paths(ctx,n,ctx["ca"])
    b=_pw_paths(ctx,m,ctx["cb"])
    if fit is not None:
        offsets=_pc_offsets(fit)
        a-=offsets
        b-=offsets
    g=a[:,:,None,:]-b[:,None,:,:]
    if ctx["cost"]>0:
        delta_a=np.zeros(g.shape[:3])
        delta_b=np.zeros_like(delta_a)
        for step in range(1,_PW_HORIZON):
            prev=g[:,:,:,step-1]
            block_a=(prev>0)&(prev<=1.5)
            block_b=(prev<0)&(prev>=-1.5)
            # Aproximación local. El rival y los terceros pueden bloquear la misma vuelta una sola vez.
            if ctx["nearby"]:
                pool=np.sort([t+step*pace for t,pace in ctx["nearby"]])
                for block,times in ((block_a,a[:,:,None,step-1]+delta_a),(block_b,b[:,None,:,step-1]+delta_b)):
                    ix=np.searchsorted(pool,times,side="left")-1
                    block|=(ix>=0)&(times-pool[ix]<=1.5)
            delta_a+=ctx["cost"]*(block_a-ctx["exposure"][n])
            delta_b+=ctx["cost"]*(block_b-ctx["exposure"][m])
            g[:,:,:,step]+=delta_a-delta_b
    return g

def _pw_simulate(ctx,fit=None):
    grid=_pw_grid(ctx,fit)
    k=ctx["decision"]
    last=grid[:,:,:,-1]
    ii,jj=np.indices(last.shape[1:])
    spot=np.maximum(ii,jj)+1
    post=grid[:,ii,jj,spot]
    matched=last[:,np.arange(7),np.arange(7)]
    gain_a=matched[:,None,:]-last
    gain_b=last-matched[:,:,None]
    def stats(arr):
        lo,hi=np.quantile(arr,[.05,.95],axis=0,method="inverted_cdf")
        return arr.mean(axis=0),lo,hi
    result={}
    for key,arr in (("exit",post),("fixed",last),("gain_a",gain_a),("gain_b",gain_b)):
        for label,v in zip(("mean","p05","p95"),stats(arr)):result[key+"_"+label+"_s"]=v
    for key,arr in (("exit",post),("fixed",last)):
        result[key+"_p_a"]=np.mean(arr<0,axis=0)+.5*np.mean(arr==0,axis=0)
    result["p_gain_a"]=np.mean(gain_a>0,axis=0)
    result["p_gain_b"]=np.mean(gain_b>0,axis=0)
    for j,v in enumerate(grid.mean(axis=0).transpose(2,0,1)):result["gap_"+str(j+1)+"_s"]=v
    return [dict(case_id=ctx["meta"]["case_id"],stop_a=k+i+1,stop_b=k+j+1,
             exit_lap=k+max(i,j)+2,fixed_lap=k+8,
             tactic="COVER" if i==j else ("UNDERCUT" if ((i<j)==(ctx["gap"]>0)) else "OVERCUT"),
             **{col:float(z[i,j]) for col,z in result.items()}) for i in range(7) for j in range(7)]

def simulate_pit_window(data,pit_loss,benchmark,session_key,driver_a,driver_b,cut_lap=18,compound_a=None,compound_b=None,version="duel-1"):
    """API para un duelo declarado. No usa PitDuel, vueltas de salida, etiquetas ni planes del futuro."""
    history=[]
    for session in _pw_sessions(data).itertuples():
        if session.session_key!=session_key:
            if session.start_us<_CAL_FREEZE and session.end_us<_CAL_FREEZE:
                history.append(_pw_archive(_pw_race(data,session,[],pit_loss,benchmark)))
            continue
        r=_pw_race(data,session,history,pit_loss,benchmark)
        cars=_pw_crossings(r["data"]["laps"],cut_lap)
        if not {driver_a,driver_b}.issubset(cars):raise ValueError("missing_clock")
        ca=compound_a or _pw_next(cars[driver_a].compound)
        cb=compound_b or _pw_next(cars[driver_b].compound)
        ctx,why=_pw_prefix(r,cut_lap,driver_a,driver_b,ca,cb)
        if ctx is None:raise ValueError(why)
        if version=="duel-2":
            fit=_pw_calibration(ctx,r,_pc_profiles(data,pit_loss,session.start_us))
            return {**ctx["meta"],**fit},pd.DataFrame(_pw_simulate(ctx,fit))
        if version!="duel-1":raise ValueError("unknown_version")
        return dict(ctx["meta"]),pd.DataFrame(_pw_simulate(ctx))
    raise ValueError("unknown_session")

def _pw_metrics(scores):
    g=scores.loc[scores.status.eq("scored")]
    groups=[("all",g),("undercut",g[g.tactic=="UNDERCUT"]),("overcut",g[g.tactic=="OVERCUT"]),
            ("early",g[g.period=="early"]),("late",g[g.period=="late"]),("prospective",g[g.period=="prospective"])]
    output=[]
    for label,z in groups:
        if z.empty:continue
        output.append(dict(cohort=label,n_pairs=len(z),n_gp=z.session_key.nunique(),n_changed=int(z.changed.sum()),
            correct=int(z.correct.sum()),held_correct=int((~z.changed).sum()),coverage=int(z.covered.sum()),
            mae_s=float(z.error_s.abs().mean()),hold_mae_s=float(z.actual_gain_s.abs().mean()),
            bias_s=float(z.error_s.mean()),brier=float(((z.p_change-z.changed.astype(float))**2).mean()),
            mean_p_change=float(z.p_change.mean()),width_s=float((z.p95_s-z.p05_s).mean())))
    return pd.DataFrame(output)

def _pw_calibration(ctx,r,profiles):
    cars=_pw_crossings(r["data"]["laps"],ctx["decision"])
    field=[getattr(cars[n],"track_temperature_c",None) for n in (ctx["a"],ctx["b"])]
    observed=[float(t) for t in field if pd.notna(t)]
    return _pc_fit(profiles,r["session"],ctx,float(np.mean(observed)) if observed else np.nan)

def pitwindow_analysis(data,pit_loss,benchmark,duels,*,calibrated=False):
    profiles=_pc_profiles(data,pit_loss) if calibrated else []
    fits={}
    alternative={}
    cases={}
    matrices={}
    evaluations=[]
    archive=[]
    for session in _pw_sessions(data).itertuples():
        sid=int(session.session_key)
        r=_pw_race(data,session,archive,pit_loss,benchmark)
        rows=r["data"]["laps"]
        def register(k,a,b,ca,cb,snapshot):
            key=f"{sid}-{k}-{a}-{b}-{ca[0]}{cb[0]}"
            if key not in cases:
                ctx,why=_pw_prefix(r,k,a,b,ca,cb)
                if ctx is None:return None,why
                cases[key]=dict(ctx["meta"],snapshot=bool(snapshot))
                matrices[key]=_pw_simulate(ctx)
                if calibrated:
                    fits[key]=_pw_calibration(ctx,r,profiles)
                    alternative[key]=_pw_simulate(ctx,fits[key])
            return key,"ok"
        # V18. Elegir las parejas sin abrir los eventos de boxes posteriores ni los objetivos.
        current=_pw_crossings(rows,18)
        for x,y in itertools.combinations(current.values(),2):
            if x.team==y.team or not 0<abs(x.cross_us-y.cross_us)<=3000000:continue
            if x.cross_us<y.cross_us:x,y=y,x
            register(18,int(x.driver_number),int(y.driver_number),_pw_next(x.compound),_pw_next(y.compound),True)
        # Contraste retrospectivo. Usar la vuelta y el compuesto elegidos como hipótesis explícitas.
        # El atacante A es siempre quien llegó detrás al final de la vuelta de corte.
        for d in duels.loc[duels.session_key.eq(sid)].sort_values(["early_lap","early_number","late_number"]).itertuples():
            first,last=int(d.early_lap),int(d.late_lap)
            k=first-1
            early,late=int(d.early_number),int(d.late_number)
            row=dict(session_key=sid,season=int(session.season),gp_slug=str(session.gp_slug),early_number=early,
                     late_number=late,early_lap=first,late_lap=last,cut_lap=k,exit_lap=last+1,
                     period="prospective" if session.start_us>=1797552000000000 else ("late" if session.start_us>=_CAL_FREEZE else "early"))
            evaluations.append(row)
            origin=_pw_crossings(rows,k)
            if not {early,late}.issubset(origin):
                row.update(status="missing_clock")
                continue
            initial=(origin[early].cross_us-origin[late].cross_us)/1e6
            if not 0<abs(initial)<=3:
                row.update(status="outside_gap")
                continue
            if d.same_team:
                row.update(status="same_team")
                continue
            a,b,sa,sb=(early,late,first,last) if initial>0 else (late,early,last,first)
            def tyre(n,stop):
                next_lap=rows.loc[rows.driver_number.eq(n)&rows.lap_number.eq(stop+1),"compound"]
                return str(next_lap.iloc[0]) if len(next_lap)==1 else None
            ca,cb=tyre(a,sa),tyre(b,sb)
            if ca not in _STRAT_TYRES or cb not in _STRAT_TYRES:
                row.update(status="wet_or_unknown")
                continue
            key,status=register(k,a,b,ca,cb,False)
            if key is None:
                row.update(status=status)
                continue
            pred=matrices[key][(sa-k-1)*7+(sb-k-1)]
            # El resultado se abre después de calcular las 49 celdas.
            finish=_pw_crossings(rows,last+1)
            if not {a,b}.issubset(finish):
                row.update(status="missing_exit")
                continue
            gap=(finish[a].cross_us-finish[b].cross_us)/1e6
            if not gap:
                row.update(status="tie_exit")
                continue
            prob=pred["exit_p_a"]
            row.update(status="scored",case_id=key,cutoff_us=cases[key]["cutoff_us"],stop_a=sa,stop_b=sb,
                   tactic=pred["tactic"],actual_gap_s=gap,initial_gap_s=abs(initial),actual_gain_s=abs(initial)-gap,
                   estimate_s=pred["exit_mean_s"],p05_s=pred["exit_p05_s"],p95_s=pred["exit_p95_s"],
                   p_change=prob,changed=bool(gap<0),correct=bool((prob>.5)==(gap<0)),
                   error_s=pred["exit_mean_s"]-gap,covered=bool(pred["exit_p05_s"]<=gap<=pred["exit_p95_s"]))
        if session.start_us<_CAL_FREEZE:
            archive.append(_pw_archive(r))
    windows=pd.DataFrame(cases.values())
    plans=pd.DataFrame([v for grid in matrices.values() for v in grid])
    scored=pd.DataFrame(evaluations)
    for k in ["stop_a","stop_b","cutoff_us"]:scored[k]=scored[k].astype("Int64")
    for k in ["changed","covered","correct"]:scored[k]=scored[k].astype("boolean")
    result=dict(PitWindow=windows,PitWindowPlan=plans,PitWindowValidation=scored,PitWindowMetrics=_pw_metrics(scored))
    if calibrated:
        other=pd.DataFrame([v for grid in alternative.values() for v in grid])
        comp=scored.loc[scored.status.eq("scored")].copy()
        selected=other.set_index(["case_id","stop_a","stop_b"])
        key=pd.MultiIndex.from_frame(comp[["case_id","stop_a","stop_b"]])
        matched=selected.loc[key]
        for dest,src in (("estimate_s","exit_mean_s"),("p_change","exit_p_a"),("p05_s","exit_p05_s"),("p95_s","exit_p95_s")):
            comp[dest]=matched[src].to_numpy()
        comp["error_s"]=comp.estimate_s-comp.actual_gap_s
        comp["correct"]=comp.p_change.gt(.5).eq(comp.changed)
        comp["covered"]=comp.actual_gap_s.between(comp.p05_s,comp.p95_s)
        result.update(PitWindowFit=pd.DataFrame(fits.values()),PitWindowPlanV2=other,
                      PitWindowScoreV2=comp.reset_index(drop=True),PitWindowMetricsV2=_pw_metrics(comp))
    return result

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Duelo v3. Restringir la ganancia de goma fresca al alcanzar tráfico proyectado."""
import numpy as np
import pandas as pd


def _oc_reentry(ctx,fit):
    """Un solo descuento acumulado por plan. La circulación de base permanece en v2."""
    fresh,tail=fit["fresh_s"],fit["tail_s"]
    k=ctx["decision"]
    discount=np.zeros((7,7,8))
    evidence=[]
    for i in range(7):
        for j in range(7):
            sign=int(j>i)-int(j<i)
            # Índice de vuelta de salida del primero, medido desde el corte.
            step=min(i,j)+2
            n=np.clip(np.arange(1,9)-step,0,abs(i-j))
            boost=fresh*np.minimum(n,3)+tail*np.maximum(n-3,0)
            ahead=slower=0.
            if sign and fresh>0:
                car=ctx["field"][ctx["a"] if sign>0 else ctx["b"]]
                pace=car["pace"]
                target=((car["cross"]-ctx["cut"])/1e6+step*pace
                        +ctx["service"]["pit_s"]+car["penalty_s"])
                best=0.
                for t,p in ctx["nearby"]:
                    gap=target-(t+step*p)
                    if gap<=0 or p<=pace:continue
                    # La restricción más fuerte domina. No acumular coches de la misma fila.
                    progress=n*(p-pace)+boost-gap
                    if progress[-1]>best:
                        best=float(progress[-1])
                        ahead,slower=float(gap),float(p-pace)
                    discount[i,j]=np.maximum(discount[i,j],np.clip(progress,0.,fresh))
            loss=float(discount[i,j,-1])
            evidence.append(dict(case_id=ctx["meta"]["case_id"],stop_a=k+i+1,stop_b=k+j+1,
                discount_s=loss,signed_s=sign*loss,ahead_s=ahead,slower_s=slower))
            discount[i,j]*=sign
    return discount,evidence

def _oc_plans(ctx,fit):
    grid=_pw_grid(ctx,fit)
    delta,evidence=_oc_reentry(ctx,fit)
    grid+=delta
    return _oc_summarize(ctx,grid),evidence

def _oc_summarize(ctx,grid):
    """Mismos horizontes y referencia de cobertura que _pw_simulate, después del ajuste."""
    k=ctx["decision"]
    last=grid[:,:,:,-1]
    ii,jj=np.indices(last.shape[1:])
    spot=np.maximum(ii,jj)+1
    post=grid[:,ii,jj,spot]
    matched=last[:,np.arange(7),np.arange(7)]
    gain_a=matched[:,None,:]-last
    gain_b=last-matched[:,:,None]
    def stats(arr):
        lo,hi=np.quantile(arr,[.05,.95],axis=0,method="inverted_cdf")
        return arr.mean(axis=0),lo,hi
    result={}
    for key,arr in (("exit",post),("fixed",last),("gain_a",gain_a),("gain_b",gain_b)):
        for label,v in zip(("mean","p05","p95"),stats(arr)):result[key+"_"+label+"_s"]=v
    for key,arr in (("exit",post),("fixed",last)):
        result[key+"_p_a"]=np.mean(arr<0,axis=0)+.5*np.mean(arr==0,axis=0)
    result["p_gain_a"]=np.mean(gain_a>0,axis=0)
    result["p_gain_b"]=np.mean(gain_b>0,axis=0)
    for j,v in enumerate(grid.mean(axis=0).transpose(2,0,1)):result["gap_"+str(j+1)+"_s"]=v
    return [dict(case_id=ctx["meta"]["case_id"],stop_a=k+i+1,stop_b=k+j+1,
             exit_lap=k+max(i,j)+2,fixed_lap=k+8,
             tactic="COVER" if i==j else ("UNDERCUT" if ((i<j)==(ctx["gap"]>0)) else "OVERCUT"),
             **{col:float(z[i,j]) for col,z in result.items()}) for i in range(7) for j in range(7)]

def simulate_pit_window_v3(data,pit_loss,benchmark,session_key,driver_a,driver_b,cut_lap=18,
                           compound_a=None,compound_b=None):
    """Matriz con hipótesis declaradas y diagnóstico de reincorporación, sin resultados reales."""
    archive=[]
    for session in _pw_sessions(data).itertuples():
        if session.session_key==session_key:
            r=_pw_race(data,session,archive,pit_loss,benchmark)
            cars=_pw_crossings(r["data"]["laps"],cut_lap)
            if not {driver_a,driver_b}.issubset(cars):raise ValueError("missing_clock")
            ctx,why=_pw_prefix(r,cut_lap,driver_a,driver_b,compound_a or _pw_next(cars[driver_a].compound),
                               compound_b or _pw_next(cars[driver_b].compound))
            if ctx is None:raise ValueError(why)
            fit=_pw_calibration(ctx,r,_pc_profiles(data,pit_loss,session.start_us))
            plans,audit=_oc_plans(ctx,fit)
            return {**ctx["meta"],**fit,"model_version":"duel-3"},pd.DataFrame(plans),pd.DataFrame(audit)
        if session.end_us<_CAL_FREEZE:
            archive.append(_pw_archive(_pw_race(data,session,[],pit_loss,benchmark)))
    raise ValueError("unknown_session")

def overcut_analysis(data,pit_loss,benchmark,windows):
    """Reconstruir el prefijo sin pasar resultados, vueltas de parada ni estados futuros al cálculo."""
    catalog=windows["PitWindow"]
    fits=windows["PitWindowFit"].set_index("case_id")
    archive=[]
    matrices={}
    diagnostics={}
    for session in _pw_sessions(data).itertuples():
        r=_pw_race(data,session,archive,pit_loss,benchmark)
        for c in catalog.loc[catalog.session_key.eq(session.session_key)].itertuples():
            ctx,status=_pw_prefix(r,c.cut_lap,c.driver_a,c.driver_b,c.to_a,c.to_b)
            if ctx is None or ctx["cut"]!=c.cutoff_us or ctx["meta"]["case_id"]!=c.case_id:
                raise ValueError("Corte de boxes inconsistente "+status)
            fit=fits.loc[c.case_id].to_dict()
            if not fit["latest_train_us"]<fit["training_limit_us"]<=min(session.start_us,ctx["cut"],_CAL_FREEZE):
                raise ValueError("Perfil fuera del corte")
            matrices[c.case_id],diagnostics[c.case_id]=_oc_plans(ctx,fit)
        if session.start_us<_CAL_FREEZE:archive.append(_pw_archive(r))
    def flatten(groups):
        return pd.DataFrame([row for key in catalog.case_id for row in groups[key]])
    plans=flatten(matrices)
    # Una vez cerradas las matrices, usar los planes históricos únicamente para el contraste.
    scores=windows["PitWindowScoreV2"].copy()
    keys=["case_id","stop_a","stop_b"]
    selected=plans.set_index(keys).loc[pd.MultiIndex.from_frame(scores[keys])]
    for dst,src in (("estimate_s","exit_mean_s"),("p_change","exit_p_a"),("p05_s","exit_p05_s"),("p95_s","exit_p95_s")):
        scores[dst]=selected[src].to_numpy()
    scores["error_s"]=scores.estimate_s-scores.actual_gap_s
    scores["correct"]=scores.p_change.gt(.5).eq(scores.changed)
    scores["covered"]=scores.actual_gap_s.between(scores.p05_s,scores.p95_s)
    return dict(PitWindowReentry=flatten(diagnostics),PitWindowPlanV3=plans,
                PitWindowScoreV3=scores,PitWindowMetricsV3=_pw_metrics(scores))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
