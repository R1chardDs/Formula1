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
max_minutes = 25
tracking = 1
max_sessions = 8
max_requests = 12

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

%run RI_Modelos

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

LAB_VERSION = "ri-2-8aa7817ea7bd174e"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

HISTORY_SHA = '61e92abd6f11f8ee7c75c15f9a0ce7109a36b33c26e148a2a9a9166547aef7d3'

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

def lab_analyze(ctx,active,result):
    lab_check(int(tracking) in (0,1),"tracking debe ser 0 o 1")
    if mode=="refresh":
        lab_ingest(ctx,active,result)
        if result["status"]=="PARTIAL":return
        result["status"]="FAILED"
    snapshot=lab_snapshot(active)
    snapshot["tracking"]=int(tracking)
    history_buf=(RI_ROOT.parent/"history"/(HISTORY_SHA+".json.gz")).read_bytes()
    history_raw=gzip.decompress(history_buf)
    lab_check(ri_hash(history_raw)==HISTORY_SHA,"No se pudo validar la referencia histórica")
    snapshot["historical"]=HISTORY_SHA
    version=ri_hash([LAB_VERSION,snapshot])
    ctx["release_id"]=version
    result["analysis_id"]=version
    old=lab_rows("Gold","AnalysisRelease")
    lab_check(len(old)<=1,"Versiones analíticas ambiguas")
    if old and old[0]["analysis_id"]==version:
        checks=json.loads(old[0]["checks_json"])
        if mode=="verify":
            for k,stamp in checks.items():
                df=spark.table(lab_name("Silver" if k=="StrategyPitHistory" else "Gold",k)).where(RIF.col("analysis_id")==version)
                lab_check(lab_fingerprint(df)==(stamp["n"],stamp["signature"]),"Verificar "+k)
        result.update(status="UNCHANGED",counts={k:v["n"] for k,v in checks.items()})
        return
    lab_check(mode!="verify","Primero publicar esta versión")
    data=lab_inputs(active,snapshot)
    n=len(data["laps"])
    result["inputs"]=dict(laps=n,eligible=int(data["laps"].pace_ok.sum()),
       intervals=int(data["laps"].interval_s.notna().sum()),review=int(data["laps"].gap_review.sum()))
    tables={}
    for fn in (explore_analysis,telemetry_analysis,strategy_analysis):
        lab_budget(ctx)
        tables.update(fn(data))
    tables.update(history_analysis(json.loads(history_raw)))
    lab_budget(ctx)
    # Se conserva la referencia anterior y se valida contra las mismas sesiones y planes.
    tables.update(calibration_analysis(data,tables["StrategyPitBenchmark"]))
    risk=tables["StrategyRisk"]
    eligible=risk[risk.status.eq("scored")]
    lab_check(len(risk.session_key.unique())==len(active)
              and eligible.groupby(["session_key","scope"]).engine.nunique().eq(3).all()
              and eligible.width_s.gt(0).all() and eligible.interval_score_s.ge(eligible.width_s).all(),
              "Cobertura o intervalos de estrategia")
    old_validation=tables["StrategyValidation"]
    old_validation=old_validation[old_validation.evaluation_status.eq("conditional_actions")]
    pairs=eligible[(eligible.design=="finish") & (eligible.engine=="v1") & (eligible.scope=="observed")]
    compared=pairs.merge(old_validation,on="session_key",validate="one_to_one")
    lab_check(len(compared)==len(old_validation)==len(pairs)
              and np.allclose(compared.error_s,compared.time_error_s,atol=1e-6,rtol=0),
              "El control de estrategia no reproduce el original")
    lab_budget(ctx)
    # V3 es un contraste experimental. El pronóstico de referencia v2 conserva sus tablas.
    candidate=strategy_v3_analysis(data,tables["StrategyPitBenchmark"],risk)
    forecasts=candidate["StrategyForecast"]
    episodes=candidate["StrategyEpisodes"]
    lab_check(forecasts.session_key.nunique()==len(active)
              and forecasts.loc[forecasts.status.eq("scored"),"width_s"].gt(0).all()
              and not episodes.duplicated(["session_key","segment_no","elapsed_s"]).any()
              and episodes.available_us.lt(episodes.stop_us).all()
              and episodes.loc[episodes.n_prior.eq(0),"median_left_s"].isna().all()
              and candidate["StrategyForecastPlans"].feasible.any(),
              "Revisar proyecciones y tramos de control de carrera")
    tables.update(candidate)
    lab_budget(ctx)
    # Las ventanas se crean con el prefijo disponible. PitDuel selecciona el contraste retrospectivo.
    windows=pitwindow_analysis(data,tables["PitLoss"],tables["StrategyPitBenchmark"],tables["PitDuel"],calibrated=True)
    catalog=windows["PitWindow"]
    grid=windows["PitWindowPlan"]
    backtest=windows["PitWindowValidation"]
    lab_check(catalog.case_id.is_unique and catalog.initial_gap_s.between(0.,3.).all()
              and set(catalog.case_id)==set(grid.case_id) and grid.groupby("case_id").size().eq(49).all()
              and not grid.duplicated(["case_id","stop_a","stop_b"]).any()
              and grid.exit_p_a.between(0.,1.).all() and grid.fixed_p_a.between(0.,1.).all()
              and grid.exit_lap.eq(grid[["stop_a","stop_b"]].max(axis=1)+1).all()
              and grid.loc[grid.stop_a.eq(grid.stop_b),["gain_a_mean_s","gain_b_mean_s"]].eq(0).all().all()
              and len(backtest)==len(tables["PitDuel"])
              and set(backtest.case_id.dropna()).issubset(catalog.case_id),
              "Revisar las parejas, escenarios y etiquetas de boxes")
    v2=windows["PitWindowPlanV2"]
    fit=windows["PitWindowFit"]
    scored=windows["PitWindowScoreV2"]
    keys=["case_id","stop_a","stop_b","fixed_lap","exit_lap","tactic"]
    lab_check(set(fit.case_id)==set(catalog.case_id) and fit.case_id.is_unique
              and fit.latest_train_us.lt(fit.training_limit_us).all() and fit.training_limit_us.le(_CAL_FREEZE).all()
              and fit.fresh_s.between(0.,2.).all() and fit.tail_s.between(0.,fit.fresh_s).all()
              and grid[keys].equals(v2[keys]) and v2.exit_p_a.between(0,1).all() and v2.fixed_p_a.between(0,1).all()
              and v2.loc[v2.stop_a.eq(v2.stop_b),["gain_a_mean_s","gain_b_mean_s"]].eq(0).all().all()
              and scored.case_id.is_unique and set(scored.case_id)==set(backtest.loc[backtest.status.eq("scored"),"case_id"]),
              "Revisar calibración de paradas y corte de entrenamiento")
    tables.update(windows)
    lab_budget(ctx)
    # Mantener los planes v1 y v2. Validar la nueva matriz y los descuentos antes de publicar.
    third=overcut_analysis(data,tables["PitLoss"],tables["StrategyPitBenchmark"],windows)
    reentry=third["PitWindowReentry"]
    v3=third["PitWindowPlanV3"]
    score3=third["PitWindowScoreV3"]
    cap=reentry.case_id.map(fit.set_index("case_id").fresh_s)
    direction=np.sign(reentry.stop_b-reentry.stop_a)
    lab_check(v2[keys].equals(v3[keys]) and reentry[keys[:3]].equals(v3[keys[:3]])
              and reentry.discount_s.between(0.,cap).all()
              and reentry.loc[direction.eq(0),"discount_s"].eq(0.).all()
              and np.allclose(direction*reentry.discount_s,reentry.signed_s,rtol=0,atol=1e-8)
              and all(np.allclose(v3[col]-v2[col],reentry.signed_s,rtol=0,atol=1e-8)
                      for col in ("exit_mean_s","fixed_mean_s"))
              and v3.exit_p_a.between(0,1).all() and v3.fixed_p_a.between(0,1).all()
              and score3[keys[:3]+["changed","actual_gap_s"]].equals(scored[keys[:3]+["changed","actual_gap_s"]]),
              "Revisar los límites del beneficio de neumáticos y las referencias del duelo")
    tables.update(third)
    lab_budget(ctx)
    tables.update(predict_analysis(data,tracking=bool(int(tracking))))
    if int(tracking):
        import mlflow
        last=mlflow.last_active_run()
        if last is not None:result["mlflow"]=last.info.run_id
    lab_check(len(tables["RaceFeatures"])==n and len(tables["DriverPerformance"])==len(data["entries"]),"Filas analíticas")
    pred=tables["LapPredictions"]
    lab_check(not pred.duplicated(["driver_id","lap_number","model_name"]).any()
              and int(pred.issued.sum())>0 and not pred.loc[pred.issued,"prediction_s"].isna().any(),"Predicción sin valor")
    lab_check(len(tables["TelemetryTrace"])>0 and tables["StrategySimulation"].feasible.any(),"Evidencia incompleta")
    checks={}
    stamp=ri_now()
    for name,frame in tables.items():
        lab_budget(ctx)
        frame=frame.reset_index(drop=True).assign(analysis_id=version,published_at=stamp)
        layer="Silver" if name=="StrategyPitHistory" else "Gold"
        checks[name]=lab_version_write(layer,name,frame,"analysis_id",[version])
    lab_check(active==lab_releases() and all(snapshot[k]==v for k,v in lab_snapshot(active).items()),
              "El histórico cambió antes de publicar")
    result["counts"]={k:v["n"] for k,v in checks.items()}
    pointer=pd.DataFrame([dict(profile="race",analysis_id=version,run_id=ctx["run_id"],published_at=stamp,
                  code_version=LAB_VERSION,source_json=ri_json(snapshot),checks_json=ri_json(checks),
                  experiment_run=result.get("mlflow") or "untracked",python_version=platform.python_version(),
                  pandas_version=pd.__version__,numpy_version=np.__version__)])
    lab_pointer("Gold","AnalysisRelease",pointer,"profile","analysis_id")
    result["status"]="PUBLISHED"

notebookutils.notebook.exit(lab_run("analysis",lab_analyze))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
