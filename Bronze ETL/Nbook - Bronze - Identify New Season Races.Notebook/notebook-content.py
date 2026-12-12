# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# PARAMETERS CELL ********************

Prm_Season_Year = 2025

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable
import pyspark.sql.functions as F

BASE = "abfss://F1_Lab@onelake.dfs.fabric.microsoft.com/Lake_F1_Bronze.Lakehouse/Tables/"
CATALOG = BASE + "dbo/All_Races"
BATCH = BASE + "staging/All_Races"
JOIN_RACE = "t.season = s.season AND t.race_id = s.race_id"


def read_delta(path):
    return spark.read.format("delta").load(path)


def catalog_rows(df):
    # Solo catálogos anuales. No llevar el histórico de resultados al controlador.
    rows = df.take(501)
    if len(rows) > 500:
        raise RuntimeError("Volumen inesperado. Comprobar filtro de temporada.")
    return [row.asDict() for row in rows]


def index_catalog(rows, year):
    result = {}
    for row in rows:
        rid = row["race_id"]
        if not rid or rid < 0 or row["season"] != year or row["bronze"] not in ("Y", "N"):
            raise RuntimeError(f"Catálogo inválido, temporada {year}, race_id {rid}")
        if rid in result:
            raise RuntimeError(f"Catálogo duplicado para {year}/{rid}. Conciliar antes de continuar.")
        result[rid] = row
    return result


def plan_catalog(source, target, year):
    if year < 2006:
        raise RuntimeError("La promoción de Old_Qualifying está deshabilitada. Usar un proceso histórico revisado.")
    if not source:
        raise RuntimeError("Índice vacío. Validar la publicación del calendario y el HTML antes de reemplazar el lote.")
    current = index_catalog(target, year)
    incoming = {}
    for raw in source:
        row = raw.copy()
        rid = row["race_id"]
        if (row["season"] != year or not rid or rid < 0 or not (row["gp"] or "").strip()
                or not row["url"] or f"/{year}/races/{rid}/" not in row["url"]
                or row["sprint"] not in ("Y", "S", "N") or (year < 2021 and row["sprint"] != "N")):
            raise RuntimeError(f"Índice inválido para {year}/{rid}. Revisar temporada, ID, GP, URL y sprint.")
        if rid in incoming:
            old = incoming[rid]
            if any(old[k] != row[k] for k in ("url", "gp", "date_text", "sprint")):
                raise RuntimeError(f"Dos versiones de {year}/{rid} en el mismo índice.")
            if (row["scraped_at_utc"] or "") <= (old["scraped_at_utc"] or ""):
                continue
        existing = current.get(rid, {})
        row["bronze"] = existing.get("bronze", "N")
        row["silver"] = existing.get("silver") or "N"
        incoming[rid] = row
    missing = {rid for rid, row in current.items() if row["bronze"] == "N"} - set(incoming)
    if missing:
        raise RuntimeError(f"El índice no incluye carreras pendientes de {year}: {sorted(missing)}")
    absent = set(current) - set(incoming)
    if absent:
        print(f"ALERTA {year}: las carreras ya cerradas {sorted(absent)} no figuran en el índice. Se conserva el histórico.")
    return list(incoming.values())


year = int(Prm_Season_Year)
index_path = BASE + "staging/Season_Races"
source = read_delta(index_path)
previous = read_delta(CATALOG).filter(F.col("season") == year)
planned = plan_catalog(catalog_rows(source), catalog_rows(previous), year)
# Materializar la pequeña lista rompe el linaje antes de sobrescribir Season_Races.
season = spark.createDataFrame(planned, schema=source.schema)
pending = season.filter(F.col("bronze") == "N")
pending_ids = {r["race_id"] for r in planned if r["bronze"] == "N"}
if pending_ids:
    # Reanudar actualiza metadatos de pendientes sin restablecer marcas ni tocar las Y.
    metadata = {name: "s." + name for name in ("url", "gp", "sprint", "date_text", "scraped_at_utc")}
    (DeltaTable.forPath(spark, CATALOG).alias("t")
        .merge(pending.alias("s"), JOIN_RACE)
        .whenMatchedUpdate(condition="t.bronze = 'N'", set=metadata)
        .whenNotMatchedInsert(values={name: "s." + name for name in pending.columns})
        .execute())

actual = index_catalog(catalog_rows(read_delta(CATALOG).filter(F.col("season") == year)), year)
if {key for key, row in actual.items() if row["bronze"] == "N"} != pending_ids:
    raise RuntimeError("El conjunto de pendientes cambió durante la carga. Revisar concurrencia.")
season.write.format("delta").mode("overwrite").save(index_path)
pending.write.format("delta").mode("overwrite").save(BATCH)
print(f"Temporada {year}, ID pendientes {sorted(pending_ids)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
