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

"""Contratos de lectura de OpenF1. Sin red, persistencia ni autenticación al importar."""

from datetime import datetime as _ri_dt, timedelta as _ri_delta, timezone as _ri_zone
import math as _ri_math
import re as _ri_re


CORE_DATASETS = (
    "sessions", "drivers", "laps", "stints", "pit", "weather",
    "race_control", "position", "session_result",
)

# La presencia de un campo no implica que esté informado. Por ejemplo, puede
# faltar lap_duration en una vuelta parcial o el dorsal en un mensaje general.
_RI_CORE_FIELDS = {
    "sessions": ("year", "session_name", "session_type", "date_start", "date_end"),
    "drivers": ("driver_number",),
    "laps": ("driver_number", "lap_number", "date_start", "lap_duration"),
    "stints": ("driver_number", "stint_number", "lap_start", "lap_end", "compound"),
    "pit": ("driver_number", "date", "lap_number"),
    "weather": ("date", "rainfall"),
    "race_control": ("date", "category", "message"),
    "position": ("driver_number", "date", "position"),
    "session_result": ("driver_number", "number_of_laps"),
}
_RI_SIGNAL_FIELDS = {
    "car_data": ("speed", "rpm", "n_gear", "throttle", "brake", "drs"),
    "location": ("x", "y", "z"),
    "intervals": ("gap_to_leader", "interval"),
}
SIGNAL_SCHEMAS = {
    "car_data": (
        "driver_number INT, sample_time_us BIGINT, speed INT, rpm INT, n_gear INT, "
        "throttle INT, brake INT, drs INT"
    ),
    "location": "driver_number INT, sample_time_us BIGINT, x INT, y INT, z INT",
    "intervals": (
        "driver_number INT, sample_time_us BIGINT, gap_to_leader_raw STRING, "
        "gap_to_leader_s DOUBLE, gap_to_leader_laps INT, interval_raw STRING, "
        "interval_s DOUBLE, interval_laps INT"
    ),
}


def _ri_source_positive(value, field):
    if type(value) is not int or value <= 0:
        raise ValueError(f"{field}: se requiere un entero positivo")
    return value


def _ri_source_utc(value):
    """Normaliza una fecha con zona explícita y precisión de hasta microsegundos."""
    if isinstance(value, str):
        if _ri_re.search(r"[.,]\d{7,}", value):
            raise ValueError("Fecha con precisión superior al microsegundo")
        try:
            value = _ri_dt.fromisoformat(value.removesuffix("Z") + ("+00:00" if value.endswith("Z") else ""))
        except ValueError:
            raise ValueError("Fecha ISO 8601 no válida") from None
    if not isinstance(value, _ri_dt) or value.utcoffset() is None:
        raise ValueError("Se requiere fecha con zona horaria explícita")
    return value.astimezone(_ri_zone.utc)


def _ri_source_range(start_utc, end_utc):
    start, end = _ri_source_utc(start_utc), _ri_source_utc(end_utc)
    if end <= start:
        raise ValueError("La ventana debe tener duración positiva")
    return start, end


def _ri_source_check_row(dataset, row, session_key, fields):
    if not isinstance(row, dict):
        raise ValueError(f"{dataset}: se esperaba un objeto JSON por registro")
    if _ri_source_positive(row.get("session_key"), "session_key") != session_key:
        raise ValueError(f"{dataset}: sesión distinta de la solicitada")
    for field in fields:
        if field not in row:
            raise ValueError(f"{dataset}: falta el campo {field}")


def acquire_core(season: int, race_id: int, session_key: int, fetch):
    """Obtiene la carrera indicada por el mapa externo sin reescribir las respuestas.

    fetch recibe (dataset, params), aplica la política de caché, cuota y reintentos
    y devuelve una lista de dicts. La cobertura por vuelta se evalúa aparte.
    """
    _ri_source_positive(season, "season")
    _ri_source_positive(race_id, "race_id")
    _ri_source_positive(session_key, "session_key")
    data = {}
    for dataset in CORE_DATASETS:
        rows = fetch(dataset, {"session_key": session_key})
        if not isinstance(rows, list):
            raise ValueError(f"{dataset}: la respuesta debe ser una lista JSON")
        if not rows and dataset in ("sessions", "drivers", "laps", "session_result"):
            raise ValueError(f"{dataset}: faltan los registros imprescindibles de la carrera")
        if dataset == "sessions":
            if len(rows) != 1:
                raise ValueError("sessions: se esperaba una única sesión")
            session = rows[0]
            _ri_source_check_row(dataset, session, session_key, _RI_CORE_FIELDS[dataset])
            if (session["year"] != season or session["session_name"] != "Race"
                    or session["session_type"] != "Race" or session.get("is_cancelled")):
                raise ValueError("sessions: no es la carrera activa de la temporada indicada")
            _ri_source_range(session["date_start"], session["date_end"])
            meeting_key = _ri_source_positive(session.get("meeting_key"), "meeting_key")
        for row in rows:
            _ri_source_check_row(dataset, row, session_key, _RI_CORE_FIELDS[dataset])
            if row.get("meeting_key") != meeting_key:
                raise ValueError(f"{dataset}: meeting_key no corresponde a la sesión")
            if "driver_number" in _RI_CORE_FIELDS[dataset]:
                _ri_source_positive(row["driver_number"], "driver_number")
            if dataset == "laps":
                _ri_source_positive(row["lap_number"], "lap_number")
            if "date" in _RI_CORE_FIELDS[dataset]:
                _ri_source_utc(row["date"])
        data[dataset] = rows
    return data


def signal_plan(session_key, drivers, flows, start_utc, end_utc, window_minutes=0):
    """Plan JSON para requests.get(..., params=params). Intervals se lee una sola vez.

    Los operadores de los límites se componen con el signo igual del codificador
    de parámetros. Ambas ventanas incluyen la frontera. validate_signals asigna
    una muestra situada en el corte únicamente a la ventana que comienza allí.
    """
    _ri_source_positive(session_key, "session_key")
    start, end = _ri_source_range(start_utc, end_utc)
    if type(window_minutes) is not int or window_minutes < 0:
        raise ValueError("window_minutes debe ser un entero no negativo")
    if isinstance(flows, str) or isinstance(drivers, str):
        raise ValueError("Usar listas de señales y dorsales")
    flows = list(dict.fromkeys(flows))
    if not flows or any(flow not in SIGNAL_SCHEMAS for flow in flows):
        raise ValueError("Seleccionar señales admitidas de OpenF1")
    drivers = list(dict.fromkeys(_ri_source_positive(d, "driver_number") for d in drivers))
    if not drivers and any(flow != "intervals" for flow in flows):
        raise ValueError("La telemetría requiere al menos un dorsal explícito")
    step = _ri_delta(minutes=window_minutes) if window_minutes else end - start
    plan = []
    for dataset in flows:
        if dataset == "intervals":
            plan.append((dataset, {"session_key": session_key}))
            continue
        for driver in drivers:
            lo = start
            while lo < end:
                hi = lo + min(step, end - lo)
                plan.append((dataset, {
                    "session_key": session_key,
                    "driver_number": driver,
                    "date>": lo.isoformat().replace("+00:00", "Z"),
                    "date<": hi.isoformat().replace("+00:00", "Z"),
                }))
                lo = hi
    return plan


def validate_signals(dataset, rows, session_key, driver_number, start_utc, end_utc):
    """Conserva dicts originales en [inicio, fin), ordenados por fecha y dorsal."""
    if dataset not in SIGNAL_SCHEMAS or not isinstance(rows, list):
        raise ValueError("Señal desconocida o respuesta distinta de una lista")
    _ri_source_positive(session_key, "session_key")
    if driver_number is not None or dataset != "intervals":
        _ri_source_positive(driver_number, "driver_number")
    start, end = _ri_source_range(start_utc, end_utc)
    selected = {}
    for row in rows:
        _ri_source_check_row(dataset, row, session_key, _RI_SIGNAL_FIELDS[dataset])
        driver = _ri_source_positive(row.get("driver_number"), "driver_number")
        if driver_number is not None and driver != driver_number:
            raise ValueError(f"{dataset}: dorsal distinto del solicitado")
        date = _ri_source_utc(row.get("date"))
        if not start <= date < end:
            continue
        key = (date, driver)
        if key in selected:
            previous = selected[key]
            if previous != row and dict(previous, date=date) != dict(row, date=date):
                raise ValueError(f"{dataset}: contenido contradictorio para el mismo instante y dorsal")
        else:
            selected[key] = row
    return [selected[k] for k in sorted(selected)]


def _ri_source_gap(value):
    if value is None:
        return None, None, None
    if type(value) not in (int, float, str):
        raise ValueError("Intervalo no escalar")
    raw = str(value)
    laps = _ri_re.fullmatch(r"\+?(\d+)\s*LAPS?", raw.strip(), _ri_re.IGNORECASE)
    if laps:
        return raw, None, int(laps[1])
    try:
        seconds = float(raw)
    except ValueError:
        return raw, None, None  # Unidad desconocida. Conservar el valor observado.
    return raw, seconds if _ri_math.isfinite(seconds) else None, None


def as_signal(dataset, rows):
    """Proyecta señales ya validadas según SIGNAL_SCHEMAS, sin los metadatos del lote."""
    if dataset not in SIGNAL_SCHEMAS:
        raise ValueError("Señal desconocida")
    epoch = _ri_dt(1970, 1, 1, tzinfo=_ri_zone.utc)
    microsecond = _ri_delta(microseconds=1)
    result = []
    for row in rows:
        item = {
            "driver_number": _ri_source_positive(row["driver_number"], "driver_number"),
            "sample_time_us": (_ri_source_utc(row["date"]) - epoch) // microsecond,
        }
        for field in _RI_SIGNAL_FIELDS[dataset]:
            value = row[field]
            if dataset == "intervals":
                raw, seconds, laps = _ri_source_gap(value)
                item[field + "_raw"] = raw
                item[field + "_s"] = seconds
                item[field + "_laps"] = laps
            else:
                if value is not None and (type(value) is not int or not -(2**31) <= value < 2**31):
                    raise ValueError(f"{dataset}: valor no entero o fuera de rango para {field}")
                item[field] = value
        result.append(item)
    return result

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Descarga pública y memoria de bloques por contenido, solo en Files/ri de Bronze.
import gzip, hashlib, json, random, time, uuid, os
import datetime as dt
from pathlib import Path
from email.utils import parsedate_to_datetime
import requests

RI_CODE = "ri-1.0.0"
RI_ROOT = Path("/lakehouse/default/Files/ri/openf1")
def ri_now():
    return dt.datetime.now(dt.timezone.utc).isoformat()

def ri_json(obj):
    return json.dumps(obj,sort_keys=True,ensure_ascii=False,default=str,separators=(",",":"),allow_nan=False)

def ri_hash(obj):
    return hashlib.sha256(obj if isinstance(obj,bytes) else ri_json(obj).encode()).hexdigest()

def ri_rows_hash(rows):
    return ri_hash(sorted(ri_hash(r) for r in rows))

class RILimit(Exception):
    pass

class RIFetch:
    def __init__(self, ctx):
        self.ctx = ctx
        self.attempts = []
        self.blocks = {}
        self.calls = self.hits = self.size = self.compressed = 0
        self.delay_until = 0
        self.next_attempt = None
        self.last_error = None
        self.root = RI_ROOT / str(ctx["season"]) / str(ctx["race_id"]) / str(ctx["session_key"])
        if not Path("/lakehouse/default/Files").is_dir():
            raise RuntimeError("Montaje de Bronze no disponible")

    def budget(self, seconds=0):
        if time.monotonic()+seconds >= self.ctx["deadline"]:
            raise RILimit("TIME_LIMIT")

    def __call__(self,dataset,params):
        if dataset not in (*CORE_DATASETS,*SIGNAL_SCHEMAS) or params.get("session_key") != self.ctx["session_key"]:
            raise ValueError("Consulta fuera de alcance")
        if set(params)-{"session_key","driver_number","date>","date<","lap_number"}:
            raise ValueError("Filtro no permitido")
        self.budget()
        key = ri_hash(["openf1-v1",dataset,params])
        folder = self.root / dataset / key
        folder.mkdir(parents=True,exist_ok=True)
        manifest = folder/"latest.json"
        base = dict(work_key=key,dataset=dataset,query_json=ri_json(params),version="v1")
        self.blocks[key] = dict(base,status="PENDING")
        if manifest.exists() and self.ctx["mode"]!="correct":
            index=json.loads(manifest.read_text())
            digest=index["sha256"]
            if len(digest)!=64 or any(x not in "0123456789abcdef" for x in digest):
                raise ValueError("Índice de Bronze no válido")
            buf=gzip.decompress((folder/(digest+".json.gz")).read_bytes())
            if ri_hash(buf)!=digest or index["work_key"]!=key:
                raise ValueError("Huella de Bronze no válida")
            self.hits+=1
            return self.accept(base,buf,folder,ri_now(),None,False)
        for num in range(3):
            if self.calls>=self.ctx["max_requests"]:
                raise RILimit("REQUEST_LIMIT")
            delay=max(0,self.delay_until-time.monotonic())
            self.budget(delay+3)
            time.sleep(delay)
            start=ri_now()
            self.calls+=1
            self.delay_until=time.monotonic()+3.2
            retry=0
            status=None
            try:
                with requests.get("https://api.openf1.org/v1/"+dataset,params=params,
                                  timeout=(8,40),allow_redirects=False) as response:
                    status=response.status_code
                    if status==200:
                        return self.accept(base,response.content,folder,start,status,True)
                    header=response.headers.get("Retry-After","0")
                    try:retry=max(0,int(header))
                    except ValueError:
                        try:retry=max(0,parsedate_to_datetime(header).timestamp()-time.time())
                        except Exception:retry=60
            except requests.RequestException:
                status=None
            error="HTTP_"+str(status) if status else "NETWORK"
            self.last_error=error
            self.attempts.append(dict(base,started_at=start,ended_at=ri_now(),http_code=status,outcome=error))
            if status is not None and status not in (408,429) and status<500:
                raise RuntimeError(dataset+" "+error)
            wait=max(retry, (30 if status==429 else 4)*2**num)+random.random()
            self.next_attempt=(dt.datetime.now(dt.timezone.utc)+dt.timedelta(seconds=wait)).isoformat()
            if num==2:raise RILimit(error)
            self.delay_until=max(self.delay_until,time.monotonic()+wait)

    def accept(self,base,buf,folder,start,status,download):
        h=ri_hash(buf)
        path=folder/(h+".json.gz")
        rel=str(path.relative_to(RI_ROOT.parent.parent))
        row=dict(base,started_at=start,http_code=status,raw_bytes=len(buf),sha256=h,source_path=rel)
        try:
            if download and not path.exists():
                path.write_bytes(gzip.compress(buf,compresslevel=5,mtime=0))
            if download and ri_hash(gzip.decompress(path.read_bytes()))!=h:
                raise ValueError("No se pudo verificar la escritura de Bronze")
            values=json.loads(buf)
            if not isinstance(values,list) or any(not isinstance(r,dict) for r in values):
                raise ValueError("Contrato inválido en "+base["dataset"])
            row.update(logical_hash=ri_rows_hash(values),row_count=len(values),compressed_bytes=path.stat().st_size,
                       schema_hash=ri_hash(sorted(set(k for r in values for k in r))))
            if download:
                (folder/"latest.json").write_text(ri_json(dict(work_key=base["work_key"],sha256=h,created_at=ri_now())))
            self.size+=len(buf)
            self.compressed+=row["compressed_bytes"]
            self.blocks[base["work_key"]].update(status="BRONZE",source_path=rel,sha256=h,logical_hash=row["logical_hash"])
            self.next_attempt=None
            self.last_error=None
            row["outcome"]="DOWNLOADED" if download else "CACHED"
            return values
        finally:
            row.setdefault("outcome","INVALID")
            self.attempts.append(dict(row,ended_at=ri_now()))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
