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

mode = 'preflight'
max_minutes = 15
session_key = 10006
driver_number = 63
lap_cut = 18
speed = 10
replay_key = 'suzuka'
command = 'start'
delay_ms = 0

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

%run RI_Analitica

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

LAB_VERSION = "ri-2-09fc81999f4a33d4"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""Reproducción lógica en microlotes. Los consumidores solo reciben campos revelados."""
import pandas as pd
import numpy as np
import hashlib,json,time,math
from datetime import datetime as _ReplayDT,timezone as _ReplayZone

def _play_utc(us):
    return _ReplayDT.fromtimestamp(int(us)/1000000,tz=_ReplayZone.utc).isoformat(timespec="microseconds")

def _play_id(*tokens):
    return hashlib.sha256(json.dumps(tokens,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode()).hexdigest()

def _play_value(x):
    if pd.isna(x):return None
    if isinstance(x,np.generic):return x.item()
    return x

def replay_limit(laps,sid,number,lap):
    rows=laps[(laps.session_key==sid)&(laps.driver_number==number)&(laps.lap_number==lap)]
    if len(rows)!=1 or rows.available_at.isna().any():raise ValueError("El piloto carece de reloj en esa vuelta")
    return int(pd.Timestamp(rows.iloc[0].available_at).value//1000)

def replay_events(data,predictions,sid,cut,delay_ms=0):
    """Productor de solo lectura, sin resultados finales, etiquetas ni métricas futuras."""
    if not 0<=delay_ms<=60000:raise ValueError("Demora fuera del intervalo")
    s=data["sessions"].loc[data["sessions"].session_key==sid].iloc[0]
    start=int(s.start_us)
    fields={
        "laps":("lap_number","lap_duration_s","compound","stint_number","tyre_age_at_lap_start","sector_1_s","sector_2_s","sector_3_s"),
        "positions":("position_number",),"pits":("stop_number","lap_number"),
        "control":("category","flag","message"),"weather":("air_temperature_c","track_temperature_c","rainfall"),
        "predictions":("lap_number","target_lap","model_name","model_version","prediction_s","lower_90_s","upper_90_s"),
        "traffic":("interval_s","gap_to_leader_s","gap_to_leader_laps","interval_laps")
    }
    events=[]
    for kind,cols in fields.items():
        if kind=="predictions":
            frame=predictions.loc[predictions.issued & (predictions.session_key==sid)].copy()
            frame["_at"]=frame.cutoff_us
            frame["_time"]=frame.cutoff_us
        else:
            if kind not in data:continue
            base=data[kind]
            frame=base.loc[base.session_key==sid].copy()
            if kind=="traffic":
                frame["_at"]=frame["sample_time_us"]
                frame["_time"]=frame["sample_time_us"]
            else:
                frame=frame.loc[frame.available_at.notna()].copy()
                t=pd.to_datetime(frame.available_at,format="mixed",utc=True).dt.as_unit("us").astype("int64")
                frame["_time"]=t if kind=="laps" else frame.event_us
                frame["_at"]=np.maximum(t,frame._time)
        if kind=="positions":
            # Los dorsales sin cambios conservan la posición inicial observada antes de la salida.
            grid=frame.loc[frame._at.between(start-7200000000,start-1)].sort_values("_at").groupby("driver_number").tail(1).copy()
            grid["_at"]=start
            frame=pd.concat([grid,frame.loc[frame._at>=start]],ignore_index=True)
        frame=frame.loc[(frame._at>=start)&(frame._at<=cut-int(delay_ms)*1000)]
        for row in frame.to_dict("records"):
            at=int(row["_at"])+int(delay_ms)*1000
            event_time=int(row["_time"])
            n=row.get("driver_number")
            n=int(n) if pd.notna(n) else None
            payload={c:_play_value(row.get(c)) for c in cols}
            if kind=="laps" and sid==10033:
                for c in ("compound","stint_number","tyre_age_at_lap_start"):payload.pop(c,None)
            value=json.dumps(payload,sort_keys=True,ensure_ascii=False,separators=(",",":"),allow_nan=False)
            ident=_play_id("v1",sid,kind,event_time,n,value)
            events.append(dict(event_id=ident,session_key=sid,event_type=kind,event_us=event_time,
                               available_us=at,driver_number=n,driver_id=f"openf1:{sid}:{n}" if n else None,payload=value))
    priority={kind:i for i,kind in enumerate(("control","weather","positions","traffic","pits","laps","predictions"))}
    return sorted(events,key=lambda x:(x["available_us"],priority[x["event_type"]],x["event_id"]))

def replay_consume(events,run,start,cut,speed_factor,checkpoint=None,batch_us=5000000):
    """Consumidor determinista. emitted_at pertenece al reloj simulado."""
    if speed_factor not in (0,1,5,10) or batch_us<=0 or cut<start:raise ValueError("Reloj inválido")
    stream=[]; duplicates=late=0
    previous={} if checkpoint is None else checkpoint
    if previous and (previous["run"]!=run or previous["cut"]>cut):raise ValueError("Reiniciar para cambiar de reproducción")
    keys=set(previous.get("keys",[]))
    state={k:dict(v) for k,v in previous.get("state",{}).items()}
    last=start
    for event in events:
        at=event["available_us"]
        if at>cut:continue
        if event["event_id"] in keys:
            duplicates+=1
            continue
        if at<last or (previous and at<=previous['cut']):
            late+=1
        last=max(last,at)
        stream.append(event)
        keys.add(event["event_id"])
    stream.sort(key=lambda e:(e["available_us"],("control","weather","positions","traffic","pits","laps","predictions").index(e["event_type"]),e["event_id"]))
    published=[]
    for seq,ev in enumerate(stream,1+len(previous.get("keys",[]))):
        at=ev["available_us"]
        batch=(at-start)//batch_us
        emitted=start+((at-start)//speed_factor if speed_factor else 0)
        published.append(dict(**ev,replay_run_id=run,schema_version=1,sequence=seq,event_time=_play_utc(ev["event_us"]),
                        available_at=_play_utc(at),emitted_at=_play_utc(emitted),batch_number=batch))
        n=ev["driver_number"]
        if n is None:continue
        car=state.setdefault(n,dict(driver_number=n,driver_id=ev["driver_id"],session_key=ev["session_key"],
                    lap_number=0,last_lap_s=None,position_number=None,stops=0,compound=None,interval_s=None,
                    gap_to_leader_s=None,traffic_us=None,baseline_s=None,target_lap=None,boosting_s=None))
        event_type=ev["event_type"]
        payload=json.loads(ev["payload"])
        if event_type=="laps" and payload["lap_number"]>car["lap_number"]:
            car.update(lap_number=payload["lap_number"],last_lap_s=payload["lap_duration_s"],compound=payload.get("compound"),
                       baseline_s=None,boosting_s=None,target_lap=None)
        elif event_type=="predictions" and payload["lap_number"]==car["lap_number"]:
            if payload["model_name"]=="median3":
                car.update(baseline_s=payload["prediction_s"],target_lap=payload["target_lap"])
            if payload["model_name"]=="boosting":car["boosting_s"]=payload["prediction_s"]
        elif event_type=="positions":car["position_number"]=payload["position_number"]
        elif event_type=="pits":car["stops"]=max(car["stops"],payload["stop_number"])
        elif event_type=="traffic" and (not car["traffic_us"] or car["traffic_us"]<=at):
            car.update(interval_s=payload["interval_s"],gap_to_leader_s=payload["gap_to_leader_s"],traffic_us=at)
    ck=dict(run=run,cut=cut,keys=sorted(keys),state=state)
    result=[dict(v) for _,v in sorted(state.items())]
    for car in result:
        if car["traffic_us"] is None or cut-car["traffic_us"]>10000000:
            car.update(interval_s=None,gap_to_leader_s=None)
    return published,result,ck,dict(duplicates=duplicates,out_of_order=late,batches=len(set(v["batch_number"] for v in published)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def lab_replay(ctx,active,result):
    sk=int(session_key)
    request=str(command)
    lab_check(re.fullmatch("[a-zA-Z0-9_-]{1,48}",replay_key) and sk in active and
              request in ("start","pause","resume","step","reset","finish"),"Comando o sesión inválidos")
    head,=lab_rows("Gold","AnalysisRelease")
    version=head["analysis_id"]
    snapshot=json.loads(head["source_json"])
    source=next((r for r in snapshot["races"] if r[0]==sk),None)
    lab_check(source and source[1]==active[sk]["release_id"],"Actualizar el laboratorio antes de reproducir")
    run=_play_id(replay_key,version,LAB_VERSION,sk,int(driver_number),int(speed),int(delay_ms))
    result["replay_run_id"]=run
    prev=next((v for v in lab_rows("Gold","ReplayRun") if v["replay_key"]==replay_key),None)
    if request in ("resume","step","pause"):
        lab_check(prev and prev["replay_run_id"]==run,"Crear primero el reloj con idénticos parámetros")
    if request=="pause":
        ptr=dict(prev,state="PAUSED",published_at=ri_now())
        lab_pointer("Gold","ReplayRun",pd.DataFrame([ptr]),"replay_key","replay_id")
        result.update(status="PAUSED",replay_id=ptr["replay_id"]);return
    scope={sk:active[sk]}
    laps=lab_core("DriverLap",scope)
    sessions=lab_core("Session",scope)
    start=int(sessions.iloc[0].start_us)
    target_lap=int(prev["lap_cut"])+1 if request=="step" else int(lap_cut)
    if request=="finish":
        target_lap=int(laps.lap_number.max())
        clock=int(pd.to_datetime(laps.available_at,format="mixed",utc=True).max().value//1000)+int(delay_ms)*1000
    else:
        clock=replay_limit(laps,sk,int(driver_number),target_lap)+int(delay_ms)*1000
    continuation=request in ("resume","step")
    if continuation:lab_check(clock>=prev["cutoff_us"],"No se puede retroceder sin reset")
    replay_id=_play_id(run,clock)
    ctx["release_id"]=replay_id
    result.update(replay_id=replay_id,cutoff_utc=_play_utc(clock))
    if prev and prev["replay_id"]==replay_id and request!="reset":
        result.update(status="UNCHANGED",events=prev["event_count"])
        return
    data=dict(laps=laps,sessions=sessions)
    for k,t in (("positions","PositionChange"),("control","RaceControl"),("weather","Weather"),("pits","PitEvent")):
        data[k]=lab_core(t,scope)
    data["traffic"]=spark.table(lab_name("Silver","TrafficSample")).where(
        (RIF.col("traffic_id")==source[2])&(RIF.col("sample_time_us")<=clock)).toPandas()
    predictions=spark.table(lab_name("Gold","LapPredictions")).where(
        (RIF.col("analysis_id")==version)&(RIF.col("session_key")==sk)&(RIF.col("cutoff_us")<=clock)).select(
        "session_key","issued","cutoff_us","driver_number","lap_number","target_lap","model_name","model_version",
        "prediction_s","lower_90_s","upper_90_s").toPandas()
    # Solo el productor conoce el histórico. Estado y consumidor reciben un prefijo ya filtrado.
    stream=replay_events(data,predictions,sk,clock,int(delay_ms))
    begin=time.monotonic()
    events,state,checkpoint,stats=replay_consume(stream,run,start,clock,int(speed))
    elapsed=time.monotonic()-begin
    lab_check(events and state and max(v["available_us"] for v in events)<=clock,"Fuera del corte")
    # El checkpoint es el prefijo Delta ya confirmado. Restaurar y contrastar su huella.
    if continuation:
        prior=spark.table(lab_name("Gold","ReplayEvent")).where(RIF.col("replay_id")==prev["replay_id"])
        prior_ids=[r.event_id for r in prior.orderBy("sequence").select("event_id").collect()]
        lab_check(prior_ids==[r["event_id"] for r in events if r["available_us"]<=prev["cutoff_us"]],
                  "Prefijo distinto al checkpoint")
        prefix=[r for r in stream if r["available_us"]<=prev["cutoff_us"]]
        _,_,old_ck,_=replay_consume(prefix,run,start,int(prev["cutoff_us"]),int(speed))
        suffix,restored,_,continuity=replay_consume(stream,run,start,clock,int(speed),checkpoint=old_ck)
        lab_check(restored==state and prior_ids+[r["event_id"] for r in suffix]==[r["event_id"] for r in events],
                  "La reanudación difiere del recorrido continuo")
        stats["checkpoint_rows"]=len(prior_ids)
        stats["delta_events"]=len(suffix)
        stats["deduplicated"]=continuity["duplicates"]
    else:stats["delta_events"]=len(events)
    lab_budget(ctx)
    ef=pd.DataFrame(events).assign(replay_id=replay_id)
    sf=pd.DataFrame(state).assign(replay_id=replay_id,replay_run_id=run,cutoff_us=clock)
    for frame in (ef,sf):
        for col in ("driver_number","lap_number","position_number","stops","target_lap","traffic_us"):
            if col in frame:frame[col]=frame[col].astype("Int64")
        for col in ("last_lap_s","interval_s","gap_to_leader_s","baseline_s","boosting_s"):
            if col in frame:frame[col]=frame[col].astype(float)
    if prev and prev["replay_id"]==replay_id:
        lab_check(lab_fingerprint(lab_spark(ef))==lab_fingerprint(spark.table(
            lab_name("Gold","ReplayEvent")).where(RIF.col("replay_id")==replay_id)),"Reset no determinista")
    else:
        for name,frame in [("ReplayEvent",ef),("ReplayState",sf)]:
            lab_version_write("Gold",name,frame,"replay_id",[replay_id])
    ptr=dict(replay_key=replay_key,replay_id=replay_id,replay_run_id=run,analysis_id=version,
             state="FINISHED" if request=="finish" else "PAUSED",session_key=sk,driver_number=int(driver_number),
             speed=int(speed),lap_cut=target_lap,cutoff_us=clock,delay_ms=int(delay_ms),event_count=len(events),
             batch_count=int(stats["batches"]),consumer_seconds=float(elapsed),summary_json=ri_json(stats),published_at=ri_now())
    lab_pointer("Gold","ReplayRun",pd.DataFrame([ptr]),"replay_key","replay_id")
    result.update(status="PUBLISHED",events=len(events),consumer_seconds=elapsed,drivers=len(state),stats=stats)

notebookutils.notebook.exit(lab_run("replay",lab_replay))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
