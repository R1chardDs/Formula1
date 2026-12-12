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

# PARAMETERS CELL ********************

season = 0
race_id = 0
session_key = 0
mode = 'preflight'
max_requests = 24
max_minutes = 20
reason = 'none'
drivers = ''
flows = 'car_data,location'
start_utc = ''
end_utc = ''
window_minutes = 0

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Race Intelligence. Los libros del scraping y sus esquemas son de solo lectura.
import json, time, datetime as dt
ri_start = time.monotonic()
ri_utc = dt.datetime.now(dt.timezone.utc).isoformat()
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "4")
RI_LAKES = {l:f"F1_Lab.Lake_F1_{l}" for l in ("Bronze","Silver","Gold")}

def ri_config():
    sc = spark.sparkContext
    fields=["spark.driver.cores","spark.executor.cores","spark.executor.instances","spark.dynamicAllocation.maxExecutors","spark.dynamicAllocation.enabled"]
    return {"runtime":spark.version, "app_id":sc.applicationId,"parallelism":sc.defaultParallelism,
            "conf":{f:sc.getConf().get(f,"") for f in fields}}

if mode == "preflight":
    checks = {}
    for layer, ns in RI_LAKES.items():
        spark.sql("CREATE SCHEMA IF NOT EXISTS " + ns + ".ri")
        checks[layer] = len(spark.sql("SHOW TABLES IN "+ns+".ri").collect())
    check = spark.sql("SELECT COUNT(*) AS races FROM F1_Lab.Lake_F1_Gold.dbo.Dim_Races WHERE Season=2025 AND Race_Id=1256").first()[0]
    if check != 1:
        raise ValueError("No hay correspondencia única para Japón.")
    notebookutils.notebook.exit(json.dumps({"mode":mode,"tables":checks,"catalog_rows":check,**ri_config()}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run RI_Fuentes

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run RI_Medallon

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Se ejecuta después de RI_Fuentes y RI_Medallon. Esta celda no escribe tablas.
import bisect
import collections
import datetime as dt
import statistics


# El umbral es una alerta de cobertura del piloto, no la frecuencia prometida por la fuente.
# Para cada flujo se mide también el hueco máximo real, incluidos los extremos de la ventana.
_SIG_FLOW = {
    "car_data": ("CarSample", "car", 2.0, ("speed", "rpm", "n_gear", "throttle", "brake", "drs")),
    "location": ("LocationSample", "location", 2.0, ("x", "y", "z")),
    "intervals": ("Interval", "interval", 10.0, ("gap_to_leader_raw", "interval_raw")),
}
SCHEMAS.update({table: SIGNAL_SCHEMAS[flow] + ", driver_id STRING, lap_number BIGINT"
                for flow, (table, *_) in _SIG_FLOW.items()})
SCHEMAS["LapTelemetry"] = (
    "driver_number INT, driver_id STRING, lap_number BIGINT, start_us BIGINT, end_us BIGINT, "
    "window_start_us BIGINT, window_end_us BIGINT, lap_window_fraction DOUBLE, "
    "is_partial BOOLEAN, quality_flags STRING, "
    "car_samples BIGINT, car_null_samples BIGINT, car_max_gap_s DOUBLE, "
    "location_samples BIGINT, location_null_samples BIGINT, location_max_gap_s DOUBLE, "
    "interval_samples BIGINT, interval_null_samples BIGINT, interval_max_gap_s DOUBLE, "
    "speed_samples BIGINT, speed_mean_kmh DOUBLE, speed_max_kmh INT, "
    "rpm_mean DOUBLE, throttle_mean_pct DOUBLE, brake_on_sample_pct DOUBLE, "
    "interval_mean_s DOUBLE, gap_to_leader_mean_s DOUBLE"
)


def _sig_index(c):
    """Restringe el índice a vueltas con reloj propio y a la publicación elegida."""
    def read(name):
        rows = ri_read("Silver", name, c["core_id"])
        for row in rows:
            if (row["release_id"] != c["core_id"] or
                    any(row[k] != c[k] for k in ("season", "race_id", "session_key"))):
                raise ValueError("Versión de carrera incompatible")
        return rows

    session, = read("Session")
    entries = read("Entry")
    roster = {row["driver_number"]: row["driver_id"] for row in entries}
    selected = sorted({int(s.strip()) for s in drivers.split(",")}) if drivers.strip() else []
    datasets = list(dict.fromkeys(s.strip() for s in flows.split(",")))
    if not selected and datasets == ["intervals"]:
        selected = sorted(roster)
    if len(roster) != len(entries) or not selected or set(selected) - roster.keys():
        raise ValueError("Selección de dorsales no válida")
    if bool(start_utc) != bool(end_utc):
        raise ValueError("Falta un extremo de la ventana")
    lo = start_utc or session["date_start_utc"]
    hi = end_utc or session["date_end_utc"]
    begin, finish = _med_us(lo), _med_us(hi)
    if not session["start_us"] <= begin < finish <= session["end_us"]:
        raise ValueError("Ventana fuera de la sesión")
    plan = signal_plan(c["session_key"], selected, datasets, lo, hi, window_minutes)
    laps, index, untimed = {}, {n: [] for n in selected}, 0
    for lap in read("DriverLap"):
        n, k = lap["driver_number"], lap["lap_number"]
        if n not in index:
            continue
        a, b = lap["start_us"], lap["end_us"]
        if a is None or b is None:
            untimed += 1
            continue
        if a >= b or lap["driver_id"] != roster[n] or (n, k) in laps:
            raise ValueError("Vuelta incompatible")
        if a < finish and b > begin:
            laps[n, k] = dict(driver_number=n, driver_id=roster[n], lap_number=k,
                              start_us=a, end_us=b, window_start_us=max(a, begin), window_end_us=min(b, finish))
            index[n].append((a, b, k))
    for ranges in index.values():
        ranges.sort()
        if any(left[1] > right[0] for left, right in zip(ranges, ranges[1:])):
            raise ValueError("Vueltas superpuestas")
    return session, roster, plan, datasets, lo, hi, laps, index, untimed


def _sig_samples(c, f, session, roster, plan, lo, hi, index):
    """Conserva el punto de corte para comparar ambos lados antes de asignarlo."""
    carry = []
    for flow, params in plan:
        rows = f(flow, params)
        driver = params.get("driver_number")
        start, stop = params.get("date>", lo), params.get("date<", hi)
        inclusive = _med_us(stop) < _med_us(hi)
        upper = _ri_source_utc(stop) + dt.timedelta(microseconds=1) if inclusive else stop
        batch = validate_signals(flow, carry + rows if carry else rows, c["session_key"], driver, start, upper)
        carry = []
        if inclusive and batch and _med_us(batch[-1]["date"]) == _med_us(stop):
            carry = [batch.pop()]
        if any(r.get("meeting_key") != session["meeting_key"] or r["driver_number"] not in roster for r in batch):
            raise ValueError("Muestra fuera de carrera")
        # intervals se solicita por sesión. En Silver solo se incluye la selección del perfil.
        for sample in as_signal(flow, (r for r in batch if r["driver_number"] in index)):
            n, stamp = sample["driver_number"], sample["sample_time_us"]
            ranges = index[n]
            i = bisect.bisect_right(ranges, stamp, key=lambda item: item[0]) - 1
            k = ranges[i][2] if i >= 0 and stamp < ranges[i][1] else None
            sample.update(driver_id=roster[n], lap_number=k)
            yield flow, sample


def _sig_summary(lap, datasets, groups):
    """Promedios de muestras observadas. No interpolar huecos ni convertir vueltas en segundos."""
    a, b = lap["window_start_us"], lap["window_end_us"]
    fraction = (b-a) / (lap["end_us"]-lap["start_us"])
    summary = dict(lap, lap_window_fraction=fraction)
    flags = ["WINDOW_CUT"] if fraction < 1 else []
    for flow, (_, name, threshold, fields) in _SIG_FLOW.items():
        rows = groups.get(flow, [])
        count = missing = gap = None
        if flow in datasets:
            count = len(rows)
            missing = sum(any(row[col] is None for col in fields) for row in rows)
            if rows:
                times = [a] + [row["sample_time_us"] for row in rows] + [b]
                gap = max(y-x for x, y in zip(times, times[1:])) / 1e6
                if gap > threshold:
                    flags.append(name.upper()+"_GAP")
            else:
                flags.append(name.upper()+"_EMPTY")
        summary[name+"_samples"] = count
        summary[name+"_null_samples"] = missing
        summary[name+"_max_gap_s"] = gap

    def values(field, dataset="car_data"):
        return [r[field] for r in groups.get(dataset, []) if r[field] is not None]

    def average(items):
        return statistics.fmean(items) if items else None

    speed, brake = values("speed"), values("brake")
    summary.update(is_partial=bool(flags), quality_flags="|".join(flags) or "OK",
                   speed_samples=len(speed) if "car_data" in datasets else None,
                   speed_mean_kmh=average(speed), speed_max_kmh=max(speed, default=None),
                   rpm_mean=average(values("rpm")), throttle_mean_pct=average(values("throttle")),
                   brake_on_sample_pct=average([100.0 if n > 0 else 0.0 for n in brake]),
                   interval_mean_s=average(values("interval_s", "intervals")),
                   gap_to_leader_mean_s=average(values("gap_to_leader_s", "intervals")))
    return summary


def ri_signals(c, f):
    """Un resultado por vuelta intersectada. Las muestras sin reloj asociado quedan en Silver."""
    silver = {table: [] for table, *_ in _SIG_FLOW.values()}
    gold = {"LapTelemetry": []}
    checks = []

    def record(code, status, detail):
        checks.append(dict(code=code, status=status, detail=detail))

    try:
        session, roster, plan, datasets, lo, hi, laps, index, untimed = _sig_index(c)
        record("signal_scope", "WARN" if untimed else "PASS",
               f"drivers={len(index)} laps={len(laps)} untimed_session_laps={untimed} blocks={len(plan)}")
        if not laps:
            record("signal_windows", "FAIL", "timed_laps=0")
        else:
            groups = collections.defaultdict(lambda: collections.defaultdict(list))
            for flow, row in _sig_samples(c, f, session, roster, plan, lo, hi, index):
                silver[_SIG_FLOW[flow][0]].append(row)
                if row["lap_number"] is not None:
                    groups[row["driver_number"], row["lap_number"]][flow].append(row)
            for key in sorted(laps):
                gold["LapTelemetry"].append(_sig_summary(laps[key], datasets, groups[key]))
            for flow in datasets:
                table, name, threshold, fields = _SIG_FLOW[flow]
                rows = silver[table]
                matched = {r["driver_number"] for r in rows if r["lap_number"] is not None}
                absent = sum(bool(index[n]) and n not in matched for n in index)
                unassigned = sum(r["lap_number"] is None for r in rows)
                covered = sum(bool(g[flow]) for g in groups.values())
                gaps = sum((r[name+"_max_gap_s"] or 0) > threshold for r in gold["LapTelemetry"])
                nulls = {field: sum(r[field] is None for r in rows) for field in fields}
                # En intervalos se emiten novedades por sesión. Un piloto puede no
                # tener actualización en una ventana corta aunque el flujo exista.
                failed = not matched or (flow != "intervals" and absent)
                status = "FAIL" if failed else "WARN" if unassigned or gaps or covered < len(laps) else "PASS"
                record(flow+"_coverage", status,
                       f"rows={len(rows)} unassigned={unassigned} missing_drivers={absent} "
                       f"covered_laps={covered}/{len(laps)} gaps_above_{threshold}s={gaps}")
                record(flow+"_nulls", "WARN" if any(nulls.values()) else "PASS",
                       " ".join(f"{col}={n}" for col, n in nulls.items()))
            partial = sum(r["is_partial"] for r in gold["LapTelemetry"])
            record("signal_windows", "WARN" if partial else "PASS", f"partial={partial} total={len(laps)}")
    except (ValueError, TypeError, KeyError, OverflowError) as err:
        record("signal_contract", "FAIL", f"kind={type(err).__name__}")
    publishable = not any(check["status"] == "FAIL" for check in checks)
    if not publishable:
        for rows in [*silver.values(), *gold.values()]:
            rows.clear()
    return dict(silver=silver, gold=gold, checks=checks, publishable=publishable)


notebookutils.notebook.exit(ri_main('signals_'+ri_hash([drivers,flows,start_utc,end_utc])[:24],ri_signals))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
