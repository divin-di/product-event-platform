"""Commands for synthetic feeds, streaming stages and authoritative snapshots."""
from __future__ import annotations
import argparse
import json
from pathlib import Path
from .spark import create_spark
from .streaming import ingest,live_dedup,live_windows
from .snapshot import build_snapshot


def main():
    p=argparse.ArgumentParser()
    p.add_argument("stage",choices=["ingest","dedup","windows","snapshot"])
    p.add_argument("--root",type=Path,default=Path("build/platform"))
    p.add_argument("--source",choices=["file","kafka"],default="file")
    p.add_argument("--inbox",type=Path,default=Path("build/inbox"))
    p.add_argument("--bootstrap",default="localhost:9092")
    p.add_argument("--topic",default="product-events")
    p.add_argument("--continuous",action="store_true",help="Long-running streaming stage; omit for available-now batch")
    args=p.parse_args()
    if args.stage=="snapshot" and args.continuous: p.error("Snapshot is batch only")
    args.root.mkdir(parents=True,exist_ok=True)
    spark=create_spark()
    try:
        if args.stage=="ingest":
            result=ingest(spark,args.root,args.source,args.inbox,args.bootstrap,args.topic,args.continuous)
        elif args.stage=="dedup": result=live_dedup(spark,args.root,continuous=args.continuous)
        elif args.stage=="windows": result=live_windows(spark,args.root,continuous=args.continuous)
        else: result=build_snapshot(spark,args.root)
        print(json.dumps(result,default=str,indent=2))
    finally: spark.stop()


if __name__=="__main__": main()
