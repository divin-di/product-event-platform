"""Reproducible, synthetic marketplace product behavior and fault injection."""
from __future__ import annotations
import argparse
import json
import random
from datetime import datetime,timedelta,timezone
from pathlib import Path

BASE=datetime(2025,1,1,12,tzinfo=timezone.utc)
LATE_EVENT_ID="LATE-RECOVERY-0001"
CLOCK_EVENT_ID="CLOCK-ADVANCE-0001"


def event(event_id,user_id,when,event_type,platform="web",item_id=None,cents=0,experiment=None,variant=None):
    return {"schema_version":1,"event_id":event_id,"user_id":user_id,
            "event_time":when.isoformat().replace("+00:00","Z"),"event_type":event_type,
            "platform":platform,"item_id":item_id,"revenue_cents":cents,
            "experiment_id":experiment,"variant":variant}


def write(path,rows):
    path.parent.mkdir(parents=True,exist_ok=True)
    with path.open("w",encoding="utf-8",newline="\n") as f:
        for r in rows:
            f.write((r if isinstance(r,str) else json.dumps(r,sort_keys=True,separators=(",",":")))+"\n")


def generate(root:Path,users:int=2000,seed:int=42,shards:int=1):
    if users<20: raise ValueError("At least 20 users are required")
    if not 1<=shards<=32: raise ValueError("Use 1 to 32 initial delivery shards")
    rng=random.Random(seed)
    initial=[]
    for i in range(users):
        user=f"U{i:07d}"; platform=rng.choice(["web","ios","android"])
        begin=BASE+timedelta(minutes=i%40)
        variant="A" if i%2==0 else "B"
        item=f"ITEM{i%100:04d}"
        initial.append(event(f"{user}-exposure",user,begin,"experiment_exposure",platform,
                             experiment="checkout_v2",variant=variant))
        initial.append(event(f"{user}-open",user,begin+timedelta(seconds=5),"app_open",platform))
        initial.append(event(f"{user}-view",user,begin+timedelta(minutes=1),"view_item",platform,item))
        # Synthetic behavior intentionally differs by variant; not a study of real users.
        if rng.random() < (0.48 if variant=="A" else 0.54):
            initial.append(event(f"{user}-cart",user,begin+timedelta(minutes=3),"add_to_cart",platform,item))
            if rng.random() < (0.52 if variant=="A" else 0.58):
                initial.append(event(f"{user}-purchase",user,begin+timedelta(minutes=5),"purchase",platform,item,
                                     rng.randint(500,15000)))
        if i%3==0:
            # Independent session after 40+ minutes of inactivity.
            initial.append(event(f"{user}-open2",user,begin+timedelta(minutes=50),"app_open",platform))
            initial.append(event(f"{user}-view2",user,begin+timedelta(minutes=51),"view_item",platform,item))
        if i%97==0:
            initial.append(dict(initial[-1]))
    # Crossover, conflicting event ID, malformed and invalid records.
    initial.append(event("CROSSOVER-1","U0000000",BASE+timedelta(minutes=10),"experiment_exposure",
                         experiment="checkout_v2",variant="B"))
    initial.append(event("CONFLICT-1","U0000001",BASE+timedelta(minutes=11),"view_item",item_id="ITEMA"))
    initial.append(event("CONFLICT-1","U0000001",BASE+timedelta(minutes=11),"view_item",item_id="ITEMB"))
    initial.extend(["{bad json",{**event("INVALID-1","U0000000",BASE,"purchase",item_id="ITEMA",cents=100),
                                  "revenue_cents":-50},
                    {**event("INVALID-2","U0000000",BASE,"app_open"),"schema_version":999}])
    rng.shuffle(initial)
    clock=[event(CLOCK_EVENT_ID,"U_CLOCK",BASE+timedelta(days=1,hours=2),"app_open")]
    late=[event(LATE_EVENT_ID,"U0000002",BASE+timedelta(minutes=7),"purchase",item_id="ITEM0002",cents=1299),
          event("LATE-VIEW-1","U0000003",BASE+timedelta(minutes=2),"view_item",item_id="ITEM0003"),
          dict(next(r for r in initial if isinstance(r,dict) and r["event_id"]=="U0000002-open"))]
    for batch,rows in (("01_initial",initial),("02_clock_advance",clock),("03_late",late)):
        n=shards if batch=="01_initial" else 1
        for shard in range(n):
            write(root/batch/f"events-{shard:03}.jsonl",rows[shard::n])
    return { "users_requested": users, "initial_records":len(initial),"clock_records":len(clock),"late_records":len(late), "initial_shards":shards }


if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--out",type=Path,default=Path("build/deliveries"))
    p.add_argument("--users",type=int,default=2000);p.add_argument("--seed",type=int,default=42)
    p.add_argument("--shards",type=int,default=1)
    a=p.parse_args();print(json.dumps(generate(a.out,a.users,a.seed,a.shards),indent=2))
