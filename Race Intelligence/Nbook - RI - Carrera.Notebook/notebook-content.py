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

# Referencias de Jolpica-F1, https://api.jolpi.ca/ergast/f1/
# CC BY-NC-SA 4.0, uso personal no comercial. https://github.com/jolpica/jolpica-f1/blob/main/TERMS.md
# Bronze retiene las páginas de vueltas y un catálogo reducido sin fechas de nacimiento.
RI_JOLPICA = {
    "drivers": "02553274c73bfa3d1d3cb9af223b15977a369ce0d88626a6cbf7d8039a20f487",
    "laps_10033": "9f7ef1383a6051f764c2ebc2b2641cf628147c9aad58a9e8ca73a50800a5957c",
    "laps_11428": "6a6b489b5200aa9d29d87fcaa8b3e501eea0bd53afa0cd1238f9313bcabdf88d"
}
RI_REPAIRS = {(2025,1259,10033):(6,"miami",1002,446,19,13,3),
              (2026,1301,11428):(22,"losail",1139,8,30,8,13)}

def ri_reference(f,ds):
    f.budget()
    digest=RI_JOLPICA[ds]
    folder=RI_ROOT.parent/"jolpica"/ds
    payload=gzip.decompress((folder/(digest+".json.gz")).read_bytes())
    if ri_hash(payload)!=digest:raise ValueError("Referencia sin verificar")
    context=f.ctx
    key=ri_hash(["jolpica",ds,digest,context["profile"],context["session_key"]])
    base=dict(work_key=key,dataset="jolpica_"+ds,query_json=ri_json(dict(snapshot=digest)),version="jolpica-1")
    f.blocks[key]=dict(base,status="PENDING")
    f.hits+=1
    return f.accept(base,payload,folder,ri_now(),None,False)

def ri_pilot_index(ref):
    result={}
    used=set()
    for row in ref:
        y,driver=row["year"],row["driverId"]
        _med_require(re.fullmatch("[a-z0-9_-]+",driver) and (y,driver) not in used,"driver_reference")
        used.add((y,driver))
        name=row["givenName"]+" "+row["familyName"]
        if not row["code"]:continue
        key=(y,row["code"],ri_pilot_name(name))
        _med_require(key not in result,"ambiguous_driver")
        result[key]=(driver,name)
    return result

def ri_pilot_name(name):
    normalized=_med_norm(name)
    return _RI_ALIASES.get(normalized,normalized)

def ri_person(index,y,code,name):
    key=y,code,ri_pilot_name(name)
    _med_require(code and key in index,"unresolved_driver")
    return index[key]

def ri_restore(scope,raw,official,pits,index,pages):
    """Solo aplica el patrón de discrepancias auditado. No modifica las filas de Bronze."""
    year,rid,sid=scope
    rnd,track,total,absent,changed,clocks,deletions=RI_REPAIRS[scope]
    miami=sid==10033
    by_id=_med_unique(official,lambda r:ri_person(index,year,r["Driver_Code"],r["Driver_Name"])[0],"duplicate_person")
    expected={(int(r["Car_Number"]),lap) for r in official for lap in range(1,int(r["Laps"])+1)}
    times={}
    for page in pages:
        event,=page["RaceTable"]["Races"]
        _med_require(int(page["offset"])==len(times) and int(page["total"])==total and
                     (int(event["season"]),int(event["round"]),event["Circuit"]["circuitId"],event["date"])==
                     (year,rnd,track,_RI_EVENTS[year,rid][-1]),"lap_reference_scope")
        for block in event["Laps"]:
            lap=_med_int(block["number"])
            for item in block["Timings"]:
                _med_require(item["driverId"] in by_id,"lap_reference_driver")
                k=int(by_id[item["driverId"]]["Car_Number"]),lap
                m=re.fullmatch(r"(\d+):([0-5]\d)\.(\d{3})",item["time"])
                _med_require(k not in times and m,"lap_reference_duplicate_or_time")
                times[k]=int(m[1])*60000+int(m[2])*1000+int(m[3])
    _med_require(len(times)==total and times.keys()==expected and min(times.values())>0,"lap_reference_coverage")
    source=_med_unique(raw["laps"],lambda r:(r["driver_number"],r["lap_number"]),"duplicate_lap")
    missing=expected-source.keys()
    diffs={k for k in expected & source.keys() if round(1000*source[k]["lap_duration"])!=times[k]}
    first={k for k in expected if k[1]==1}
    shifted={(n,21) for n in (5,6,16,27,30,43,44,87)} if not miami else set()
    _med_require(len(missing)==absent and len(diffs)==changed and diffs==first|shifted,"lap_pattern_changed")
    if miami:
        _med_require(all((n,j) in missing for n,_ in first for j in range(2,25))
                     and all(2<=j<=25 for _,j in missing),"miami_gap_changed")
        pairs={(n,1):(n,25 if (n,25) in missing else 24) for n,_ in first}
    else:
        pairs={(n,21):(n,22) for n,_ in shifted}
        _med_require(missing==set(pairs.values()),"qatar_gap_changed")
    _med_require(all(round(1000*source[k]["lap_duration"])==times[v] for k,v in pairs.items()),"unverified_shift")
    totals=collections.Counter()
    for (n,lap),ms in times.items():totals[n]+=ms
    matched=0
    for r in raw["session_result"]:
        n=r["driver_number"]
        if r.get("duration") is None:continue
        # FIA Miami documento 72. La sanción no se añade a ninguna vuelta.
        penalty=5000 if miami and n==22 else 0
        _med_require(round(1000*r["duration"])==totals[n]+penalty,"race_clock",f"driver={n}")
        matched+=1
    _med_require(matched==clocks,"clock_coverage")
    deleted=set()
    for r in raw["race_control"]:
        msg=r["message"]
        if "DELETED" not in msg:continue
        m=re.search(r"CAR (\d+) .*?DELETED .*? LAP (\d+)\b",msg)
        _med_require(m,"deleted_lap_message")
        k=int(m[1]),int(m[2])
        _med_require(k in expected,"deleted_lap_scope")
        deleted.add(k)
    _med_require(len(deleted)==deletions,"deleted_lap_count")
    changes=set()
    stints=[dict(x) for x in raw["stints"]]
    realigned=[]
    if miami:
        # Una única parada verificada y dos compuestos distintos por piloto con parada.
        stops=_med_unique(pits,lambda r:int(r["Car_Number"]),"pit_reference")
        observed=_med_unique(raw["pit"],lambda r:r["driver_number"],"pit_provider")
        _med_require(len(stops)==18 and stops.keys()==observed.keys(),"miami_stops")
        for n,row in stops.items():
            pit=int(row["Lap"])
            _med_require(pit==observed[n]["lap_number"] and
                         round(1000*float(row["Pit_Secs"]))==round(1000*observed[n]["lane_duration"]),"pit_mismatch")
            a,b=sorted([r for r in stints if r["driver_number"]==n],key=lambda r:r["stint_number"])
            old=a["lap_end"]
            _med_require(a["lap_start"]==1 and b["lap_start"]==old+1 and a["compound"]!=b["compound"]
                         and (n,pit+1) in expected,"miami_stints")
            if old!=pit:
                realigned.append(n)
                a["_original_end"]=old
                a["lap_end"],b["lap_start"]=pit,pit+1
                changes.update((n,k) for k in range(min(pit,old)+1,max(pit,old)+1) if (n,k) in expected)
        _med_require(len(realigned)==15,"stint_pattern")
    merged=[]
    for key in sorted(source.keys() | expected):
        n,k=key
        flags=[]
        if key in diffs or key in missing:
            row=dict(driver_number=n,lap_number=k,meeting_key=raw["sessions"][0]["meeting_key"],
                     session_key=sid,date_start=None,lap_duration=times[key]/1000)
            flags.append("JOLPICA_MISSING" if key in missing else "JOLPICA_REPLACED")
        else:row=dict(source[key])
        if key in deleted:flags.append("LAP_DELETED")
        if key in changes:flags.append("STINT_REALIGNED")
        if flags:row["_ri_flags"]=flags
        merged.append(row)
    checks=[dict(code="lap_reference",status="WARN",
                 detail=f"Jolpica-F1 CC BY-NC-SA 4.0 new={absent} replaced={changed} matched={total-absent-changed} sha256={RI_JOLPICA['laps_'+str(sid)]}"),
            dict(code="race_clock",status="PASS",detail=f"verified_ms={matched} separate_penalty_ms={5000 if miami else 0}"),
            dict(code="deleted_laps",status="WARN",detail=f"excluded_pace={len(deleted)} keys={_med_ranges(deleted)}")]
    if miami:checks.append(dict(code="stint_realign",status="WARN",
        detail=f"official_openf1_stops=18 adjusted={len(realigned)} laps={len(changes)} drivers={sorted(realigned)}"))
    return dict(raw,laps=merged,stints=stints),checks

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# La clave original identifica la participación. Una persona puede cambiar de dorsal.
_RI_BRIDGE="driver_number BIGINT, driver_id STRING, person_id STRING, core_id STRING"
RI_DDL.update({
    "DriverIdentity":_RI_BRIDGE+", official_name STRING, official_code STRING, provider_code STRING, evidence STRING",
    "DriverBridge":_RI_BRIDGE,
    "DimDriver":"person_id STRING, driver_name STRING, driver_code STRING, source STRING, first_year INT, last_year INT, entries INT",
    "IdentityRelease":"code_version STRING, source_hash STRING, core_hash STRING, summary_json STRING"
})

def ri_people(mapping,index):
    bridge=[]
    persons={}
    seen=set()
    for r in sorted(mapping,key=lambda r:(r["season"],r["valid_from_utc"],r["driver_number"])):
        y,n,key=r["season"],r["driver_number"],r["session_key"]
        _med_require(r["driver_id"]==f"openf1:{key}:{n}" and r["review_status"]=="matched"
                     and r["official_code"]==r["provider_code"] and
                     ri_pilot_name(r["official_name"])==ri_pilot_name(r["provider_name"]),"identity_inputs")
        slug,name=ri_person(index,y,r["official_code"],r["official_name"])
        pid="jolpica:"+slug
        _med_require((pid,key) not in seen,"person_twice")
        seen.add((pid,key))
        bridge.append(dict(season=y,race_id=r["race_id"],session_key=key,driver_number=n,driver_id=r["driver_id"],
                           person_id=pid,core_id=r["release_id"],official_name=r["official_name"],
                           official_code=r["official_code"],provider_code=r["provider_code"],
                           evidence="official+openf1+jolpica:season+code+name"))
        person=persons.setdefault(pid,dict(person_id=pid,first_year=y,entries=0,source="Jolpica-F1 CC BY-NC-SA 4.0"))
        person.update(driver_name=name,driver_code=r["official_code"],last_year=y,entries=person["entries"]+1)
    _med_require(bridge and len({r["driver_id"] for r in bridge})==len(bridge),"duplicate_participation")
    return bridge,list(persons.values())

def ri_identity_model(c,f):
    from pyspark.sql.functions import col as spark_col
    # El candado de escritura ya está tomado. Solo se leen versiones vigentes de carrera.
    releases=[r for r in ri_control_rows("Gold","Release") if r["profile"]=="core"]
    current=_med_unique(releases,lambda r:r["release_id"],"duplicate_release")
    expected={}
    for rel,r in current.items():
        expected[(rel,r["season"],r["race_id"],r["session_key"])]=json.loads(r["summary_json"])["DriverMap"]
    _med_require(current and all(v>0 for v in expected.values()),"empty_core")
    mapping=[r.asDict() for r in spark.table(ri_name("Silver","DriverMap")).where(
        spark_col("release_id").isin(list(current))).collect()]
    counts=collections.Counter((r["release_id"],r["season"],r["race_id"],r["session_key"]) for r in mapping)
    _med_require(counts==expected,"incomplete_mapping")
    previous=ri_control_rows("Gold","IdentityRelease")
    _med_require(len(previous)<=1,"identity_pointer")
    c["active"]=previous[0]["release_id"] if previous else None
    idx=ri_pilot_index(ri_reference(f,"drivers"))
    bridge,persons=ri_people(mapping,idx)
    if previous:
        prior={r["driver_id"]:r["person_id"] for r in ri_read("Gold","DriverBridge",c["active"])}
        _med_require(prior and all(prior.get(r["driver_id"],r["person_id"])==r["person_id"] for r in bridge),
                     "identity_reassignment")
    keys=tuple(s.strip().split()[0] for s in _RI_BRIDGE.split(","))+("season","race_id","session_key")
    links=[{k:r[k] for k in keys} for r in bridge]
    c["core_hash"]=ri_hash(sorted(current))
    c["release_id"]=ri_hash([ri_version(c),"identities",RI_JOLPICA["drivers"],c["core_hash"],
                             ri_rows_hash(bridge),ri_rows_hash(persons)])
    return [("Silver","DriverIdentity",bridge),("Gold","DimDriver",persons),("Gold","DriverBridge",links)]

def ri_identity_stage(c,f,model,m):
    rel=c["release_id"]
    for layer,name,rows in model:
        f.budget()
        if rel!=c["active"]:ri_write(c,layer,name,rows,predicate="release_id='"+rel+"'")
        saved=ri_read(layer,name,rel)
        cols=list(rows[0])
        if len(saved)!=len(rows) or ri_rows_hash([{k:r[k] for k in cols} for r in saved])!=ri_rows_hash(rows):
            raise ValueError("No coinciden las identidades de "+name)
        m["counts"][name]=len(saved)
    if rel==c["active"]:return "UNCHANGED"
    f.budget()
    refs=ri_control_rows("Gold","Release")
    if ri_hash(sorted(r["release_id"] for r in refs if r["profile"]=="core"))!=c["core_hash"]:
        raise RuntimeError("Cambió el catálogo de carreras")
    pointer=dict(code_version=ri_version(c),source_hash=RI_JOLPICA["drivers"],core_hash=c["core_hash"],
                 summary_json=ri_json(m["counts"]))
    ri_write(c,"Gold","IdentityRelease",[pointer],merge="t.profile=s.profile")
    if [r["release_id"] for r in ri_control_rows("Gold","IdentityRelease")]!=[rel]:
        raise RuntimeError("Versión incorrecta de pilotos")
    return "PUBLISHED"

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
    if scope in RI_REPAIRS:
        c["recovery"]=True
        # El origen completo se valida antes de reemplazar medidas en memoria.
        original=build_core(*scope,raw,c["official"],c["pits"])
        try:
            ref=ri_pilot_index(ri_reference(f,"drivers"))
            pages=ri_reference(f,"laps_"+str(scope[2]))
            updated,controls=ri_restore(scope,raw,c["official"],c["pits"],ref,pages)
        except _RIInvalid as exc:
            original["publishable"]=False
            original["checks"].append(dict(code=exc.args[0],status="FAIL",detail=exc.args[1]))
            return original
        result=build_core(*scope,updated,c["official"],c["pits"])
        result["checks"].extend(controls)
        return result
    def compute():
        return build_core(*scope,raw,c["official"],c["pits"])
    result=compute()
    if any(q["code"]=="lap_coverage" and q["status"]=="FAIL" for q in result["checks"]):
        # Una vuelta común o un dorsal testigo. No se repite la sesión entera.
        have={(r["driver_number"],r["lap_number"]) for r in raw["laps"]}
        missing=sorted((int(o["Car_Number"]),k) for o in c["official"] for k in range(1,int(o["Laps"])+1)
                       if (int(o["Car_Number"]),k) not in have)
        if missing:
            by_lap=scope[0]==2026 and len({lap for _,lap in missing})==1
            field,value=("lap_number",missing[0][1]) if by_lap else ("driver_number",missing[0][0])
            try:
                probe=f("laps",{"session_key":scope[2],field:value})
            except RuntimeError as err:
                if str(err)!="laps HTTP_404":raise
                result["checks"].append(dict(code="targeted_retry",status="WARN",detail=f"{field}={value} HTTP_404 recovered=0"))
                return result
            if any(r.get("session_key")!=scope[2] or r.get(field)!=value or
                   r.get("meeting_key")!=raw["sessions"][0]["meeting_key"] for r in probe):
                raise ValueError("Respuesta fuera del alcance de la comprobación")
            extra=[r for r in probe if (r["driver_number"],r["lap_number"]) in missing]
            if extra:
                raw["laps"].extend(extra)
                result=compute()
            result["checks"].append(dict(code="targeted_retry",status="WARN",detail=f"{field}={value} recovered={len(extra)}"))
    return result

notebookutils.notebook.exit(ri_main("identities",ri_identity_model) if mode=="identities" else ri_main("core",ri_core))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
