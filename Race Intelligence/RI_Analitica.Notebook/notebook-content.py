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

TRAFFIC_VERSION = "9a23467ff01352f3"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Intervalos en el instante conocido. Conservar la unidad y la antigüedad."""
import numpy as np
import pandas as pd
import re

def traffic_session(rows, session, roster, laps):
    sid=int(session["session_key"])
    intervals=pd.DataFrame(rows)
    if not len(intervals) or not (intervals.session_key.eq(sid) & intervals.meeting_key.eq(session["meeting_key"])).all():
        raise ValueError(f"Intervalos de otra sesión o sesión vacía {sid}")
    intervals["sample_time_us"]=(pd.to_datetime(intervals.date,utc=True,format="mixed").dt.as_unit("us").astype("int64"))
    start=int(session["start_us"])
    end=max(int(session["end_us"]),int(laps.end_us.max())+1)
    intervals=intervals[intervals.sample_time_us.between(start,end,inclusive="left")].copy()
    ids=roster.set_index("driver_number").driver_id
    intervals["driver_id"]=intervals.driver_number.map(ids)
    if intervals.driver_id.isna().any():raise ValueError(f"Dorsal ajeno a la carrera {sid}")
    keys=["driver_number","sample_time_us"]
    intervals=intervals.drop_duplicates(keys+["gap_to_leader","interval"])
    dup=intervals.duplicated(keys,keep=False)
    # Un reloj ambiguo no elige arbitrariamente la última lectura.
    intervals["ambiguous"]=dup
    intervals.loc[dup,["interval","gap_to_leader"]]=None
    intervals=intervals.drop_duplicates(keys).copy()
    fields=[]
    for key in ("interval","gap_to_leader"):
        val=intervals[key].astype("string").str.strip()
        secs=pd.to_numeric(val,errors="coerce").astype(float)
        interval_laps=pd.to_numeric(val.str.extract(r"(?i)^\+?(\d+)\s*LAPS?$",expand=False),errors="coerce")
        intervals[key+"_s"]=secs.where(np.isfinite(secs)&(secs>=0))
        intervals[key+"_laps"]=interval_laps.astype("Int64")
        fields.extend([key+"_s",key+"_laps"])
    intervals["release_id"]=session["release_id"]
    intervals["season"]=int(session["season"])
    intervals["race_id"]=int(session["race_id"])
    return intervals[["release_id","season","race_id","session_key","driver_id",*keys,"ambiguous",*fields]].sort_values(keys).reset_index(drop=True)

def traffic_enrich(laps,intervals,ttl_s=10):
    out=laps.copy().reset_index(drop=True)
    fields=["interval_s","gap_to_leader_s","interval_age_s"]
    out[fields]=np.nan
    for sid,grp in out.groupby("session_key",sort=False):
        eligible=grp[grp.start_us.notna()]
        if sid not in intervals or eligible.empty:continue
        right=intervals[sid]
        left=eligible[["driver_number","start_us"]].copy()
        left['row_index']=left.index
        left['start_us']=left.start_us.astype('int64')
        left['driver_number']=left.driver_number.astype('int64')
        right=right.astype({"driver_number":"int64","sample_time_us":"int64"})
        aligned=pd.merge_asof(left.sort_values("start_us"),right.sort_values("sample_time_us"),
            by="driver_number",left_on="start_us",right_on="sample_time_us",direction="backward",tolerance=int(ttl_s*1e6))
        aligned["interval_age_s"]=(aligned.start_us-aligned.sample_time_us)/1e6
        if (aligned.interval_age_s<0).any():raise ValueError("Observación futura")
        out.loc[aligned.row_index,fields]=aligned[fields].to_numpy(dtype=float)
    # Conservar los retrasos extremos en Silver. No describen tráfico cercano.
    out['gap_review']=out.interval_s.gt(120)|out.gap_to_leader_s.gt(400)
    out.loc[out.gap_review,["interval_s","gap_to_leader_s"]]=np.nan
    return out

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Escritura aislada por versión y comprobación de Delta antes de publicar."""
import numpy as np
import pandas as pd
import re, json, time, uuid, platform
from pyspark.sql import functions as RIF
from delta.tables import DeltaTable

def lab_name(layer, name):
    if layer not in RI_LAKES or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,74}",name):
        raise ValueError("Nombre de tabla no admitido")
    return RI_LAKES[layer]+".ri."+name

def lab_check(condition,label):
    if not condition:raise ValueError(label)

def lab_inventory():
    RI_KNOWN.clear()
    for ns in RI_LAKES.values():
        for item in spark.sql("SHOW TABLES IN "+ns+".ri").collect():
            RI_KNOWN.add(ns+".ri."+item.tableName)

def lab_rows(layer,name):
    t=lab_name(layer,name)
    if t not in RI_KNOWN:return []
    spark.catalog.refreshTable(t)
    return [r.asDict() for r in spark.table(t).collect()]

def lab_releases():
    rows=lab_rows("Gold","Release")
    active={r["session_key"]:r for r in rows if r["profile"]=="core"}
    lab_check(active and len(active)==sum(r["profile"]=="core" for r in rows),"Duplicación o falta de carreras")
    return active

def lab_core(name,active,layer="Silver"):
    return spark.table(lab_name(layer,name)).where(RIF.col("release_id").isin([r["release_id"] for r in active.values()])).toPandas()

def lab_spark(pdf):
    from pandas.api.types import is_float_dtype,is_integer_dtype,is_bool_dtype
    lab_check(len(pdf)>0 and not pdf.columns.duplicated().any(),"Salida vacía o columnas duplicadas")
    types={}
    x=pdf.copy()
    for k in x.columns:
        lab_check(re.fullmatch("[a-zA-Z][a-zA-Z0-9_]*",k),"Columna no válida "+k)
        s=x[k]
        if is_bool_dtype(s):types[k]="BOOLEAN"
        elif is_integer_dtype(s):types[k]="BIGINT"
        elif is_float_dtype(s):
            types[k]="DOUBLE"
            lab_check(not np.isinf(s.to_numpy(dtype=float,na_value=np.nan)).any(),"Infinito "+k)
        else:
            sample=s.dropna()
            if len(sample) and sample.map(lambda v:isinstance(v,(bool,np.bool_))).all():
                types[k]="BOOLEAN"
            else:
                types[k]="STRING"
                x[k]=s.astype('string')
    # Usar esquema explícito incluso con particiones completamente nulas.
    ddl=",".join(f"'{k}' {kind}".replace("'",""+chr(96)) for k,kind in types.items())
    return spark.createDataFrame(x,schema=ddl).coalesce(2 if len(x)>100000 else 1)

def lab_fingerprint(df):
    row=df.select(RIF.xxhash64(*[RIF.col(k) for k in sorted(df.columns)]).alias("h")).agg(
        RIF.count("*").alias("n"),RIF.sum(RIF.col("h").cast("decimal(38,0)")).alias("sig")).first()
    return int(row.n),str(row.sig)

def lab_version_write(layer,name,pdf,version_field,versions):
    lab_check(all(re.fullmatch("[0-9a-f]{64}",s) for s in versions) and
              set(pdf[version_field])==set(versions),"Alcance fuera de versión")
    t=lab_name(layer,name)
    frame=lab_spark(pdf)
    check=lab_fingerprint(frame)
    selector=version_field+" IN ("+",".join("'"+s+"'" for s in sorted(versions))+")"
    if t in RI_KNOWN:
        frame.write.format("delta").mode("overwrite").option("replaceWhere",selector).save(ri_path(t))
    else:
        frame.write.format("delta").mode("errorifexists").saveAsTable(t)
        RI_KNOWN.add(t)
    spark.catalog.refreshTable(t)
    got=spark.table(t).where(selector)
    lab_check(check==lab_fingerprint(got) and check[0]==len(pdf),"Relectura inválida en "+name)
    return dict(n=check[0],signature=check[1])

def lab_pointer(layer,name,pdf,key,ver):
    t=lab_name(layer,name)
    lab_check(not pdf[key].duplicated().any(),"Puntero duplicado")
    frame=lab_spark(pdf)
    if t not in RI_KNOWN:
        frame.write.format("delta").mode("errorifexists").saveAsTable(t)
        RI_KNOWN.add(t)
    else:
        (DeltaTable.forPath(spark,ri_path(t)).alias("t")
         .merge(frame.alias("s"),"t."+key+"=s."+key)
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    rows=lab_rows(layer,name)
    actual={x[key]:x[ver] for x in rows}
    lab_check(len(rows)==len(actual) and all(actual[k]==v for k,v in zip(pdf[key],pdf[ver])),"Verificar puntero "+name)

def lab_budget(ctx):
    if time.monotonic()>ctx["deadline"]:raise TimeoutError("Presupuesto de tiempo consumido")

def lab_run(profile,fn):
    ctx=dict(season=None,race_id=None,session_key=None,profile=profile,run_id=str(uuid.uuid4()),
             release_id=None,mode=mode,max_requests=24,deadline=ri_start+int(max_minutes)*60)
    lab_check(mode in ("preflight","new","resume","refresh","verify") and 1<=int(max_minutes)<=25,"Parámetros no admitidos")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled","true")
    spark.conf.set("spark.sql.execution.arrow.pyspark.fallback.enabled","false")
    lab_inventory()
    active=lab_releases()
    if mode=="preflight":return ri_json(dict(status="READY",sessions=len(active),**ri_config()))
    result=dict(status="FAILED",version=LAB_VERSION,calls=0,cache=0,run_id=ctx["run_id"],**ri_config())
    held=False
    try:
        ri_lease(ctx,"RUNNING")
        held=True
        lab_inventory()
        fn(ctx,lab_releases(),result)
    finally:
        if held:
            ri_lease(ctx,result["status"])
            run=dict(status=result["status"],mode=mode,started_at=ri_utc,ended_at=ri_now(),
                     elapsed_s=round(time.monotonic()-ri_start,3),request_count=int(result["calls"]),cache_count=int(result["cache"]),
                     max_minutes=int(max_minutes),max_requests=ctx["max_requests"],code_version=LAB_VERSION,metrics_json=ri_json(result))
            ri_write(ctx,"Bronze","LoadRun",[run])
            result['elapsed_s']=run['elapsed_s']
    return ri_json(result)

def lab_ingest(ctx,active,result):
    current={r["session_key"]:r for r in lab_rows("Silver","TrafficRelease")}
    pending=[k for k in sorted(active) if current.get(k,{}).get("release_id")!=active[k]["release_id"]]
    if not pending:
        result.update(status="UNCHANGED",sessions=len(active))
        return
    lab_check(1<=int(max_sessions)<=32 and 1<=int(max_requests)<=24,"Lote fuera de presupuesto")
    ctx["max_requests"]=int(max_requests)
    selected={k:active[k] for k in pending[:int(max_sessions)]}
    sessions=lab_core("Session",selected).set_index("session_key",drop=False)
    entries=lab_core("Entry",selected)
    laps=lab_core("DriverLap",selected)
    parts=[];metadata=[];audit=[];next_call=0
    try:
        for sid,r in selected.items():
            lab_budget(ctx)
            if result["calls"]>=int(max_requests):break
            c={**ctx,"season":r["season"],"race_id":r["race_id"],"session_key":sid,"max_requests":int(max_requests)-result["calls"]}
            fetch=RIFetch(c)
            fetch.delay_until=next_call
            try:
                raw=fetch("intervals",{"session_key":sid})
            finally:
                result["calls"]+=fetch.calls;result["cache"]+=fetch.hits
                next_call=fetch.delay_until
                for a in fetch.attempts:
                    audit.append({**a,**{k:c[k] for k in ("season","race_id","session_key")}})
            header=fetch.attempts[-1]
            part=traffic_session(raw,sessions.loc[sid].to_dict(),entries[entries.session_key==sid],laps[laps.session_key==sid])
            vid=ri_hash([r["release_id"],header["sha256"],TRAFFIC_VERSION])
            part["traffic_id"]=vid
            parts.append(part)
            metadata.append(dict(session_key=sid,release_id=r["release_id"],traffic_id=vid,source_sha=header["sha256"],
                            row_count=len(part),raw_count=len(raw),ambiguous_count=int(part.ambiguous.sum()),
                            source_path=header["source_path"],run_id=c["run_id"],published_at=ri_now()))
    finally:
        if audit:
            for a in audit:
                a.update(profile="traffic",run_id=ctx["run_id"],release_id=active[a["session_key"]]["release_id"],ingested_at=ri_now())
            t=lab_name("Bronze","Attempt")
            spark.createDataFrame(audit,RI_SCOPE+", "+RI_DDL["Attempt"]).coalesce(1).write.format("delta").mode("append").save(ri_path(t))
    lab_check(parts,"No se recibieron intervalos")
    lab_budget(ctx)
    result["samples"]=lab_version_write("Silver","TrafficSample",pd.concat(parts,ignore_index=True),"traffic_id",
                                       [m["traffic_id"] for m in metadata])
    lab_check(lab_releases()==active,"Cambió el núcleo")
    lab_pointer("Silver","TrafficRelease",pd.DataFrame(metadata),"session_key","traffic_id")
    result.update(status="PUBLISHED" if len(parts)==len(pending) else "PARTIAL",
                  sessions=len(parts),pending=len(pending)-len(parts))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def lab_pace(laps,control,sessions):
    """Cotejado con la vista ri.LapPace en el endpoint SQL."""
    lengths=sessions.set_index("release_id")[["start_us","end_us"]].to_dict('index')
    masks={}
    decisions=control[control.message.fillna("").str.contains("DELETED|REINSTATED")]
    for row in decisions.sort_values(["event_us","sequence_number"]).itertuples():
        win=lengths[row.release_id]
        if row.event_us<win["start_us"] or row.event_us>win["end_us"]+7200000000:continue
        tag=re.match(r"CAR (\d+) ",row.message)
        if not tag:raise ValueError("Formato de decisión pendiente de revisar")
        prefix=(row.release_id,int(tag[1]))
        lap=re.search(r" LAP (\d+)\b",row.message)
        m=re.search(r" TIME (\d+):(\d\d)\.(\d{3})",row.message)
        ms=(int(m[1])*60000+int(m[2])*1000+int(m[3])) if m else None
        k=int(lap[1]) if lap else None
        if k is None:
            candidates=[key[2] for key,val in masks.items() if key[:2]==prefix and ms is not None and val==ms]
            if "DELETED" in row.message:
                matches=laps.loc[laps.release_id.eq(prefix[0])&laps.driver_number.eq(prefix[1])&
                                 (laps.lap_duration_s*1000).round().eq(ms),"lap_number"]
                candidates=list(matches)
            if len(candidates)!=1:raise ValueError("Tiempo de anulación ambiguo")
            k=int(candidates[0])
        if "REINSTATED" in row.message:masks.pop((*prefix,k),None)
        else:masks[(*prefix,k)]=ms
    return np.array([bool(r.is_clean) and (r.release_id,int(r.driver_number),int(r.lap_number)) not in masks
                     for r in laps.itertuples()],dtype=bool)

def lab_snapshot(active):
    identity,=lab_rows("Gold","IdentityRelease")
    current={r["session_key"]:r for r in lab_rows("Silver","TrafficRelease")}
    lab_check(all(k in current and current[k]["release_id"]==r["release_id"] for k,r in active.items()),
              "Actualizar los intervalos de carreras pendientes")
    ref=sorted((k,r["release_id"],current[k]["traffic_id"]) for k,r in active.items())
    signals=sorted(r["release_id"] for r in lab_rows("Gold","Release")
                   if r["profile"]!="core" and r["core_id"] in {a["release_id"] for a in active.values()})
    official={}
    for t in ("Qualifying","Races_Results"):
        table=RI_LAKES["Gold"]+".dbo."+t
        official[t]=int(spark.sql("DESCRIBE HISTORY "+table+" LIMIT 1").first()["version"])
    return dict(identity=identity["release_id"],races=ref,signals=signals,official=official)

def lab_inputs(active,snapshot):
    data={k:lab_core(t,active) for k,t in [("control","RaceControl"),("weather","Weather"),
         ("positions","PositionChange"),("pits","PitEvent"),("sessions","Session"),("mapping","EventMap")]}
    gold=RI_LAKES["Gold"]
    silver=RI_LAKES["Silver"]
    entries=spark.sql(f"""
      SELECT x.*, b.person_id, try_cast(q.Position AS INT) AS qualifying_position,
             try_cast(z.Position AS INT) AS finish_position
      FROM {silver}.ri.Entry x
      JOIN {gold}.ri.Release g ON x.release_id=g.release_id AND g.profile='core'
      JOIN {gold}.ri.DriverBridge b ON b.driver_id=x.driver_id AND b.core_id=x.release_id
      JOIN {gold}.ri.IdentityRelease a ON b.release_id=a.release_id
      JOIN {gold}.dbo.Races_Results z ON x.season=z.Season AND x.race_id=z.Race_Id AND x.driver_number=z.Car_Number
      LEFT JOIN {gold}.dbo.Qualifying q ON x.season=q.Season AND x.race_id=q.Race_Id AND x.driver_number=q.Car_number
    """).toPandas()
    expected=sum(json.loads(r["summary_json"])["Entry"] for r in active.values())
    lab_check(len(entries)==expected==entries.driver_id.nunique() and not entries.person_id.isna().any(),
              "Verificar las identidades y la clasificación de las carreras")
    data["entries"]=entries.sort_values(["season","race_id","driver_number"]).reset_index(drop=True)
    fields=["driver_id","person_id","driver_name","driver_code","team","qualifying_position","finish_position"]
    laps=lab_core("LapFact",active,"Gold").merge(entries[fields],on="driver_id",how="left",validate="many_to_one")
    laps=laps.merge(data["mapping"][["release_id","gp_slug","local_date"]],on="release_id",how="left",validate="many_to_one")
    laps=laps.sort_values(["local_date","driver_number","lap_number"]).reset_index(drop=True)
    lab_check(len(laps)==int(entries.official_laps.sum()) and not laps.person_id.isna().any()
              and not laps.duplicated(["driver_id","lap_number"]).any(),"Integridad de las vueltas")
    laps["pace_ok"]=lab_pace(laps,data["control"],data["sessions"])
    selected=[t for _,_,t in snapshot["races"]]
    traffic=spark.table(lab_name("Silver","TrafficSample")).where(RIF.col("traffic_id").isin(selected)).select(
        "session_key","driver_number","sample_time_us","gap_to_leader_s","interval_s").toPandas()
    lab_check(set(traffic.session_key)==set(active) and not traffic.duplicated(["session_key","driver_number","sample_time_us"]).any(),
              "Falta una sesión de tráfico o hay repeticiones")
    groups={k:g for k,g in traffic.groupby("session_key")}
    data["laps"]=traffic_enrich(laps,groups)
    # Limitar las trazas al caso investigado, aunque existan más perfiles.
    for k,t in [("cars","CarSample"),("locations","LocationSample")]:
        frame=spark.table(lab_name("Silver",t)).where((RIF.col("session_key")==10006)&
            RIF.col("release_id").isin(snapshot["signals"])&RIF.col("driver_number").isin([16,63])&
            RIF.col("lap_number").between(14,24)).toPandas()
        data[k]=frame.sort_values(["driver_number","sample_time_us","release_id"]).drop_duplicates(
            ["driver_number","sample_time_us"]).reset_index(drop=True)
    return data

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
