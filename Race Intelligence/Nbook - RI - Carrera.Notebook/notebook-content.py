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

def ri_core(c,f):
    scope=(c["season"],c["race_id"],c["session_key"])
    raw=acquire_core(*scope,f)
    if mode=="checkpoint":return None
    def compute():
        return build_core(*scope,raw,c["official"],c["pits"])
    result=compute()
    if any(q["code"]=="lap_coverage" and q["status"]=="FAIL" for q in result["checks"]):
        # Un dorsal testigo. No se inventan tiempos ni se repite una sesión entera.
        have={(r["driver_number"],r["lap_number"]) for r in raw["laps"]}
        missing=sorted((int(o["Car_Number"]),k) for o in c["official"] for k in range(1,int(o["Laps"])+1)
                       if (int(o["Car_Number"]),k) not in have)
        if missing:
            n=missing[0][0]
            probe=f("laps",{"session_key":scope[2],"driver_number":n})
            if any(r.get("session_key")!=scope[2] or r.get("driver_number")!=n for r in probe):
                raise ValueError("Respuesta fuera del alcance del dorsal de control")
            extra=[r for r in probe if (n,r["lap_number"]) in missing]
            if extra:
                raw["laps"].extend(extra)
                result=compute()
            result["checks"].append(dict(code="targeted_retry",status="WARN",detail=f"driver={n} recovered={len(extra)}"))
    return result

notebookutils.notebook.exit(ri_main("core",ri_core))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
