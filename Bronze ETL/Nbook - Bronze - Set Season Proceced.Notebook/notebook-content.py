# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# PARAMETERS CELL ********************

Prm_Season_Year = 0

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


def bronze_batch_id(rows):
    """Identifica la instantánea de staging.All_Races, sin depender del orden Spark."""
    import hashlib
    import json
    members = sorted((int(r["season"]), int(r["race_id"]), str(r["sprint"]),
                      str(r["url"]), str(r["scraped_at_utc"])) for r in rows)
    return hashlib.sha256(json.dumps(members, separators=(",", ":")).encode("utf-8")).hexdigest()


MANIFEST = BASE.removesuffix("Tables/") + "Files/control/bronze_manifest"

def required_events(year, sprint):
    if year < 2006 or sprint not in ("N", "Y", "S") or (year < 2021 and sprint != "N"):
        raise RuntimeError(f"Combinación de año y sprint no soportada: {year}/{sprint}")
    required = {"Races_Results", "Starting_Grid", "Fast_Laps", "Pit_stop", "Qualifying", "Practice_1"}
    if sprint == "N":
        required.update(("Practice_2", "Practice_3"))
    else:
        required.update(("Sprint_Race_Results", "Sprint_Starting_Grid"))
        required.add("Practice_2" if year < 2023 else "Sprint_Qualifying")
    return required


def expected_batch(batch, catalog, year):
    staged = index_catalog(batch, year)
    current = index_catalog(catalog, year)
    pending = {rid for rid, row in current.items() if row["bronze"] == "N"}
    if pending != set(staged):
        raise RuntimeError(f"Pendientes y lote difieren: {sorted(pending ^ set(staged))}")
    expected = {}
    for rid, row in staged.items():
        if (row["bronze"] != "N" or rid not in current or
                any(row[k] != current[rid][k] for k in ("sprint", "url", "scraped_at_utc"))):
            raise RuntimeError(f"Lote incompatible con dbo.All_Races para {year}/{rid}.")
        for table in required_events(year, row["sprint"]):
            expected.setdefault(table, set()).add(rid)
    return expected


def event_keys(rows, table, expected, schema):
    keys = set()
    for row in rows:
        rid = row["race_id"]
        if rid not in expected:
            raise RuntimeError(f"{schema}.{table}: carrera inesperada {rid}")
        if row["car_number"] is None:
            continue  # Notas sin dorsal no acreditan que se haya extraído la sesión.
        key = (rid, row["car_number"])
        if table == "Pit_stop":
            if row["stop"] is None:
                raise RuntimeError(f"{schema}.{table}: número de parada ausente para {key}")
            key += (row["stop"],)
        if key in keys:
            raise RuntimeError(f"{schema}.{table}: clave duplicada {key}")
        keys.add(key)
    missing = expected - {key[0] for key in keys}
    if missing:
        raise RuntimeError(f"{schema}.{table}: faltan participantes en carreras {sorted(missing)}")
    return keys


def check_copy(table, expected, stage_rows, history_rows):
    first = event_keys(stage_rows, table, expected, "staging")
    second = event_keys(history_rows, table, expected, "dbo")
    if first != second:
        raise RuntimeError(f"{table}: no coinciden las claves entre staging y dbo. Muestra {sorted(first ^ second)[:5]}")
    return first


def verify_promotion(table, expected, year, all_ids):
    columns = ["race_id", "car_number"]
    if table == "Pit_stop":
        columns.append("stop")
    # Filtrar el histórico por el lote. El staging de cada evento se reemplaza por lote.
    stage = read_delta(BASE + "staging/" + table)
    history = read_delta(BASE + "dbo/" + table).filter(
        (F.col("season") == year) & F.col("race_id").isin(sorted(all_ids)))
    if stage.filter(~F.col("season").eqNullSafe(year)).take(1):
        raise RuntimeError(f"staging.{table}: se detectaron otras temporadas.")
    return check_copy(table, expected, stage.select(*columns).toLocalIterator(),
                      history.select(*columns).toLocalIterator())


def evidence(rows, expected, verify):
    from collections import Counter
    batch_id = bronze_batch_id(rows)
    year = int(rows[0]["season"])
    ids = {row["race_id"] for row in rows}
    totals = Counter(rid for races in expected.values() for rid in races)
    records = []
    comparisons = [("Races_Results", "Starting_Grid"), ("Sprint_Race_Results", "Sprint_Starting_Grid")]
    rosters = {}
    for table, required_ids in sorted(expected.items()):
        keys = verify(table, required_ids, year, ids)
        if any(table in pair for pair in comparisons):
            rosters[table] = keys
        counts = Counter(key[0] for key in keys)
        if set(counts) != required_ids:
            raise RuntimeError(f"{table}: cobertura incompleta, no se registró el lote.")
        for rid in sorted(required_ids):
            records.append((batch_id, year, rid, table, totals[rid], counts[rid], "VALIDATED"))
    # DNS y salidas de boxes pueden explicar la diferencia. No imponer un tamaño de parrilla.
    for result, grid in comparisons:
        if grid in rosters and result in rosters and rosters[grid] != rosters[result]:
            print(f"ALERTA {year} {grid} vs {result}. Revisar (race_id, dorsal). "
                  f"Solo parrilla {sorted(rosters[grid] - rosters[result])}. "
                  f"Solo resultado {sorted(rosters[result] - rosters[grid])}.")
    return records


def validate_batch():
    batch = read_delta(BATCH)
    rows = catalog_rows(batch)
    if not rows:
        print("Lote vacío. No se actualizó ninguna carrera.")
        return
    year = int(Prm_Season_Year) or int(rows[0]["season"])
    catalog = read_delta(CATALOG).filter(F.col("season") == year)
    expected = expected_batch(rows, catalog_rows(catalog), year)
    records = evidence(rows, expected, verify_promotion)
    if bronze_batch_id(catalog_rows(read_delta(BATCH))) != bronze_batch_id(rows):
        raise RuntimeError("El lote cambió durante la validación. Revisar concurrencia.")
    # Una sola escritura al final de las validaciones. El cierre en Y queda a cargo de Gold.
    manifest = spark.createDataFrame(
        records, "batch_id string, season int, race_id int, event_table string, "
                 "expected_events int, participant_rows int, status string"
    ).withColumn("validated_at_utc", F.current_timestamp())
    if DeltaTable.isDeltaTable(spark, MANIFEST):
        condition = JOIN_RACE + " AND t.batch_id = s.batch_id AND t.event_table = s.event_table"
        (DeltaTable.forPath(spark, MANIFEST).alias("t")
            .merge(manifest.alias("s"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    else:
        manifest.write.format("delta").mode("errorifexists").save(MANIFEST)
    print(f"Bronze validado para {year}: {len(records)} sesiones, lote {bronze_batch_id(rows)}")


validate_batch()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
