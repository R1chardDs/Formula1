# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "895b8adc-96b6-4c1a-ae38-eba7a2566e4e",
# META       "default_lakehouse_name": "Lake_F1_Silver",
# META       "default_lakehouse_workspace_id": "265d92f7-0795-4b79-b272-0e06281c49c5",
# META       "known_lakehouses": [
# META         {
# META           "id": "895b8adc-96b6-4c1a-ae38-eba7a2566e4e"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# La copia Race Notes debe estar inactiva. Esta actividad cierra las notas del lote.
# Se conserva el nombre del notebook para no perder su referencia en el pipeline.
from uuid import uuid4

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



SILVER = BASE.replace("Lake_F1_Bronze.", "Lake_F1_Silver.")
GOLD = BASE.replace("Lake_F1_Bronze.", "Lake_F1_Gold.")

# Nombres físicos de las tablas Delta. La tupla contiene evento Bronze,
# destino Gold y componentes de la clave además de temporada y carrera.
FACTS = {
    "Races_Results": ("Races_Results", "Races_Results", ("Car_Number",)),
    "Starting_Grid": ("Starting_Grid", "Starting_Grid", ("Car_Number",)),
    "Fast_Laps": ("Fast_Laps", "Fast_Laps", ("Car_Number",)),
    "Pit_Stops": ("Pit_stop", "Pit_Stops", ("Car_Number", "Stops")),
    "Qualifying": ("Qualifying", "Qualifying", ("Car_number",)),
    "Practices": ("Practice", "Practices", ("Car_number", "Practice_No")),
    "Sprint_Qualifying": ("Sprint_Qualifying", "Sprint_Qualifying", ("Car_number",)),
    "Sprint_Races_Results": ("Sprint_Race_Results", "Sprint_Races_Result", ("Car_Number",)),
    "Sprint_Starting_Grid": ("Sprint_Starting_Grid", "Sprint_Starting_Grid", ("Car_Number",)),
}


def check_manifest(rows, manifest):
    batch_id = bronze_batch_id(rows)
    required = {(r["season"], r["race_id"]): required_events(r["season"], r["sprint"]) for r in rows}
    expected = {(year, rid, event) for (year, rid), events in required.items() for event in events}
    seen = set()
    for record in manifest:
        key = (record["season"], record["race_id"], record["event_table"])
        if (record["batch_id"] != batch_id or record["status"] != "VALIDATED"
                or key not in expected or key in seen
                or record["expected_events"] != len(required[key[:2]])
                or (record["participant_rows"] or 0) <= 0):
            raise RuntimeError(f"Manifiesto Bronze inválido: {key}")
        seen.add(key)
    if seen != expected:
        raise RuntimeError(f"Sesiones sin validar en Bronze: {sorted(expected - seen)[:5]}")
    return expected


def fact_keys(table, records, expected):
    event = FACTS[table][0]
    keys, sessions = set(), set()
    for record in records:
        key = tuple(record)
        if None in key or key in keys:
            raise RuntimeError(f"{table}: clave nula o duplicada {key}")
        session = f"Practice_{key[-1]}" if event == "Practice" else event
        if (*key[:2], session) not in expected:
            raise RuntimeError(f"{table}: sesión inesperada para {key}")
        keys.add(key)
        sessions.add((*key[:2], session))
    return keys, sessions


def gold_scope(table, year, ids):
    return read_delta(GOLD + "dbo/" + table).filter(
        (F.col("Season") == year) & F.col("Race_Id").isin(ids))


def validate_publication(rows, expected):
    # Las limpiezas pueden filtrar filas Bronze. Comparamos las claves de las
    # dos capas publicables, sin imponer el conteo bruto del manifiesto.
    year = rows[0]["season"]
    ids = sorted(r["race_id"] for r in rows)
    dims = catalog_rows(gold_scope("Dim_Races", year, ids).select("Season", "Race_Id", "Sprint"))
    wanted = {(r["season"], r["race_id"], r["sprint"]) for r in rows}
    if len(dims) != len(wanted) or {(d["Season"], d["Race_Id"], d["Sprint"]) for d in dims} != wanted:
        raise RuntimeError("Dim_Races de Gold incompleta, duplicada o con sprint distinto.")
    coverage = set()
    for table, (_, target, business) in FACTS.items():
        columns = ("Season", "Race_Id", *business)
        clean = read_delta(SILVER + "clean/" + table).select(*columns)
        published = gold_scope(target, year, ids).select(*columns)
        left, sessions = fact_keys(table, clean.toLocalIterator(), expected)
        right, _ = fact_keys(table, published.toLocalIterator(), expected)
        if left != right:
            raise RuntimeError(f"{table}: diferencias Silver/Gold {sorted(left ^ right)[:5]}")
        coverage.update(sessions)
    if coverage != expected:
        raise RuntimeError(f"Sesiones sin filas publicadas: {sorted(expected - coverage)[:5]}")


def validate_catalog(rows, closed=False):
    year = rows[0]["season"]
    staged = index_catalog(rows, year)
    catalog = read_delta(CATALOG).filter(
        (F.col("season") == year) & F.col("race_id").isin(sorted(staged)))
    current = index_catalog(catalog_rows(catalog), year)
    if set(staged) != set(current) or bronze_batch_id(current.values()) != bronze_batch_id(rows):
        raise RuntimeError("Cambió la versión del catálogo Bronze. No cerrar otro lote.")
    pending = [r for r in rows if current[r["race_id"]]["bronze"] == "N"]
    if closed and pending:
        raise RuntimeError("El MERGE de cierre dejó carreras pendientes.")
    return pending


def validate_batch_identity(rows):
    if bronze_batch_id(catalog_rows(read_delta(BATCH))) != bronze_batch_id(rows):
        raise RuntimeError("Cambió el lote de Bronze durante la publicación.")
    keys = {(r["season"], r["race_id"]) for r in rows}
    if lote_actual() != keys:
        raise RuntimeError("Las carreras de Bronze y Silver no coinciden.")
    if rows:
        for table in ("staging/All_Races", "clean/Dim_Races"):
            snapshot = read_delta(SILVER + table).selectExpr(
                "Season AS season", "Race_Id AS race_id", "Sprint AS sprint",
                "Web_Url AS url", "Scraped_Timestamp AS scraped_at_utc")
            if bronze_batch_id(catalog_rows(snapshot)) != bronze_batch_id(rows):
                raise RuntimeError(f"Versión de lote distinta en Silver {table}.")
        manifest = read_delta(MANIFEST).filter(F.col("batch_id") == bronze_batch_id(rows))
        return check_manifest(rows, manifest.toLocalIterator())
    return set()


def close_catalog(pending):
    # Crear la fuente desde la instantánea verificada. Un cambio concurrente
    # del catálogo nunca debe promover otra versión ni insertar nuevas carreras.
    if pending:
        changes = spark.createDataFrame(
            [(r["season"], r["race_id"], r["scraped_at_utc"], r["url"], r["sprint"]) for r in pending],
            "season int, race_id int, scraped_at_utc string, url string, sprint string")
        same = JOIN_RACE + (" AND t.scraped_at_utc = s.scraped_at_utc"
                            " AND t.url = s.url AND t.sprint = s.sprint")
        (DeltaTable.forPath(spark, CATALOG).alias("t")
            .merge(changes.alias("s"), same)
            .whenMatchedUpdate(condition="t.bronze = 'N'", set={"bronze": "'Y'"})
            .execute())



def lote_actual():
    claves = "SELECT Season, Race_Id FROM delta.`" + SILVER
    staging = spark.sql(claves + "staging/All_Races`").collect()
    lote = {tuple(fila) for fila in staging}
    if len(lote) != len(staging) or any(None in clave for clave in lote):
        raise ValueError("Claves nulas o duplicadas en staging.All_Races")
    if lote:
        limpio = spark.sql(claves + "clean/Dim_Races`").collect()
        if len(limpio) != len(lote) or {tuple(fila) for fila in limpio} != lote:
            raise ValueError("Las carreras de clean.Dim_Races no coinciden con staging")
    return lote


def publicar_notas(rows):
    validate_batch_identity(rows)
    lote = lote_actual()
    if not lote:
        return 0

    # Solo las sesiones que producen notas en la carga vigente. No publicar ni
    # purgar notas de carrera principal, históricas, vacías o sin clave válida.
    silver = f"delta.`{SILVER}clean/Races_Notes`"
    gold = f"delta.`{GOLD}dbo/Race_Notes`"
    candidatas = spark.sql(f"""
        SELECT DISTINCT n.Season, n.Race_Id, n.Event, n.Note, n.Gp_Slug
        FROM {silver} AS n
        JOIN delta.`{SILVER}staging/All_Races` AS a
          ON n.Season = a.Season AND n.Race_Id = a.Race_Id
        WHERE n.Event IN ('Practices', 'Qualifying', 'Sprint_Qualifying',
                          'Sprint Race', 'Sprint Starting Grid', 'Starting Grid')
          AND n.Note IS NOT NULL AND TRIM(n.Note) <> ''
    """)
    # Materializar solo las notas del lote antes del MERGE. Así el borrado no
    # depende de una nueva lectura diferida de la propia tabla de Silver.
    filas = candidatas.collect()
    if not filas:
        return 0
    claves = {tuple(fila[:4]) for fila in filas}
    if len(claves) != len(filas) or any(c[:2] not in lote for c in claves):
        raise ValueError("Notas con Gp_Slug contradictorio o lote cambiado")

    vista = "notas_lote_" + uuid4().hex
    spark.createDataFrame(filas, candidatas.schema).createOrReplaceTempView(vista)
    clave = """t.Season = s.Season AND t.Race_Id = s.Race_Id
               AND t.Event = s.Event AND t.Note = s.Note"""
    exacta = clave + " AND t.Gp_Slug <=> s.Gp_Slug"
    try:
        # Un reintento después de publicar no vuelve a insertar claves existentes.
        spark.sql(f"""
            MERGE INTO {gold} AS t USING {vista} AS s ON {clave}
            WHEN NOT MATCHED THEN INSERT (Season, Race_Id, Event, Note, Gp_Slug)
            VALUES (s.Season, s.Race_Id, s.Event, s.Note, s.Gp_Slug)
        """).collect()

        discrepancias = spark.sql(f"""
            SELECT 1 FROM {vista} AS s
            LEFT JOIN {gold} AS t ON {clave}
            GROUP BY s.Season, s.Race_Id, s.Event, s.Note, s.Gp_Slug
            HAVING COUNT(t.Race_Id) <> 1
                OR SUM(CASE WHEN t.Gp_Slug <=> s.Gp_Slug THEN 1 ELSE 0 END) <> 1
            LIMIT 1
        """).collect()
        if discrepancias or lote_actual() != lote:
            raise RuntimeError("Publicación sin verificar o cambio de lote. Se conservan las notas de Silver.")

        validate_batch_identity(rows)
        # Las copias idénticas acumuladas en Silver quedan cubiertas por la
        # misma fila de Gold. No se modifica ninguna fila existente en Gold.
        spark.sql(f"""
            MERGE INTO {silver} AS t USING {vista} AS s ON {exacta}
            WHEN MATCHED THEN DELETE
        """).collect()
        return len(filas)
    finally:
        spark.catalog.dropTempView(vista)



def finish_batch():
    rows = catalog_rows(read_delta(BATCH))
    if rows:
        index_catalog(rows, rows[0]["season"])
        if any(not r["scraped_at_utc"] or not r["url"] or r["bronze"] != "N" for r in rows):
            raise RuntimeError("Staging Bronze sin versión, URL o marca N.")
    expected = validate_batch_identity(rows)
    if not rows:
        print("Sin carreras pendientes. No se publicaron notas ni se actualizó Bronze.")
        return
    validate_catalog(rows)
    validate_publication(rows, expected)
    count = publicar_notas(rows)
    validate_batch_identity(rows)
    close_catalog(validate_catalog(rows))
    validate_catalog(rows, closed=True)
    print(f"Lote {bronze_batch_id(rows)} verificado: {len(rows)} carreras y {count} notas.")


finish_batch()



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
