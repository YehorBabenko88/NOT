"""Durable hourly research/primary statistics; read-only input, append snapshots only."""
from decimal import Decimal as D
from psycopg.types.json import Jsonb
from research_report import build
from experiment_engine import Costs
HOUR=3600000
DAY=86400000
def primary(c,asof):
    out={}
    for name,since in (("all",0),("utc_day",asof//DAY*DAY),("7d",asof-7*DAY),("30d",asof-30*DAY)):
        row=c.execute("""WITH x AS (SELECT *,gain*notional AS pnl FROM trades
            WHERE closed_ms IS NOT NULL AND closed_ms>=%s AND closed_ms<%s),
            eq AS (SELECT id,closed_ms,sum(pnl) OVER(ORDER BY closed_ms,id) AS equity FROM x),
            dd AS (SELECT greatest(0,max(equity) OVER(ORDER BY closed_ms,id))-equity AS loss FROM eq)
            SELECT count(*) n,count(*) FILTER(WHERE gain>0) wins,count(*) FILTER(WHERE gain<0) losses,
            coalesce(sum(pnl),0) pnl,coalesce(avg(gain),0) expectancy,
            coalesce(sum(fee*(entry+exit)*notional/entry),0) fees,coalesce(sum(funding*notional/entry),0) funding,
            coalesce(sum(pnl) FILTER(WHERE gain>0),0) profit,coalesce(-sum(pnl) FILTER(WHERE gain<0),0) loss,
            coalesce((SELECT max(loss) FROM dd),0) drawdown,
            count(*) FILTER(WHERE entry_quality='MATCH_AT_ENTRY' AND exit_quality='TICK_MODEL') tick_model,
            count(*) FILTER(WHERE exit_quality='SYNTHETIC_STOP' OR exit_quality='BOUNDARY_AMBIGUOUS') uncertain
            FROM x""",(since,asof)).fetchone()
        out[name]={k:str(v) if isinstance(v,D) else v for k,v in row.items()}
        out[name]["reasons"]={r["reason"]:r["n"] for r in c.execute("SELECT reason,count(*) n FROM trades WHERE closed_ms>=%s AND closed_ms<%s GROUP BY reason",(since,asof))}
    return out
def persist(c,cfg,asof,force=False):
    """Bucketed immutable result; never overwrite a previous snapshot."""
    asof=asof//HOUR*HOUR
    if not force and c.execute("SELECT 1 FROM report_snapshots WHERE kind='primary' AND asof_ms=%s",(asof,)).fetchone():return False
    with c.transaction():
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        stats=primary(c,asof)
    c.execute("INSERT INTO report_snapshots VALUES ('primary',%s,%s) ON CONFLICT DO NOTHING",(asof,Jsonb(stats)))
    # Research can fail independently without losing the primary snapshot.
    return True
def persist_research(c,cfg,asof):
    asof=asof//HOUR*HOUR
    if c.execute("SELECT 1 FROM report_snapshots WHERE kind='shadow_7d' AND asof_ms=%s",(asof,)).fetchone():return False
    costs=Costs(fee=D(cfg["fee"]),slip=D(cfg["slip"]),funding_hours=int(cfg.get("shadow_funding_hours",8)),funding_rate=D(cfg.get("shadow_funding_rate","0")))
    result=build(c,days=7,end=asof,with_sensitivity=False,costs=costs)
    c.execute("INSERT INTO report_snapshots VALUES ('shadow_7d',%s,%s) ON CONFLICT DO NOTHING",(asof,Jsonb(result)))
    return True
