"""Optional synthetic producer for the Kafka input adapter; no side effects without --execute."""
import argparse
import json
from pathlib import Path


def main():
    p=argparse.ArgumentParser();p.add_argument("--delivery",required=True,type=Path)
    p.add_argument("--bootstrap",default="localhost:9092");p.add_argument("--topic",default="product-events")
    p.add_argument("--execute",action="store_true")
    a=p.parse_args()
    paths=sorted(a.delivery.glob("*.jsonl"))
    if not paths: raise ValueError("No JSONL files in delivery")
    if not a.execute:
        print(f"Plan: publish {len(paths)} synthetic files to {a.topic} at {a.bootstrap}")
        return
    from kafka import KafkaProducer
    producer=KafkaProducer(bootstrap_servers=a.bootstrap,acks="all",retries=5,enable_idempotence=True)
    try:
        count=0
        for path in paths:
            for line in path.read_text().splitlines():
                try:
                    row=json.loads(line); key=str(row.get("user_id","invalid")).encode()
                except (ValueError,AttributeError): key=b"invalid"
                producer.send(a.topic,key=key,value=line.encode()).get(timeout=30)
                count+=1
        producer.flush(timeout=30)
        print(f"Published {count} messages")
    finally: producer.close(timeout=30)


if __name__=="__main__":main()
