"""Small exact fixtures for Spark SQL contracts, session and funnel semantics."""
from datetime import datetime,timedelta,timezone
import json
import unittest
from event_platform import analytics as a
from event_platform.contracts import parse
from event_platform.generate import event,BASE
from event_platform.spark import create_spark
from event_platform.snapshot import rows
from event_platform.streaming import RAW_SCHEMA


class SparkLogicTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=create_spark("product-event-unit-tests")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def raw(self,records):
        now=BASE+timedelta(days=2)
        return self.spark.createDataFrame([
            (r if isinstance(r,str) else json.dumps(r),"test","fixture",0,i,now,now.date())
            for i,r in enumerate(records)],RAW_SCHEMA)

    def canonical(self,records):
        return a.canonical(a.classify(self.raw(records)))

    def test_contract(self):
        valid=event("a","u",BASE,"app_open")
        invalid=event("b","u",BASE,"purchase",item_id="i",cents=-1)
        df=parse(self.raw([valid,invalid,"{malformed",{**valid,"schema_version":2},
                           event("future","u",BASE+timedelta(days=3),"app_open")]))
        reasons=[r.reject_reason for r in df.select("reject_reason").collect()]
        self.assertEqual(set(reasons),{None,"INVALID_REVENUE","INVALID_JSON_OR_TYPE","INVALID_SCHEMA_VERSION","FUTURE_EVENT"})

    def test_dedup_conflict_and_conservation(self):
        valid=event("a","u",BASE,"view_item",item_id="i")
        conflict=event("b","u",BASE,"view_item",item_id="i")
        rows=a.classify(self.raw([valid,valid,conflict,{**conflict,"item_id":"j"}]))
        decisions={r.row_decision:r["count"] for r in rows.groupBy("row_decision").count().collect()}
        self.assertEqual(decisions,{"ACCEPTED":1,"DUPLICATE":1,"EVENT_ID_CONFLICT":2})

    def test_timestamp_export_utc(self):
        event_df=self.canonical([event('utc','u',BASE,'app_open')])
        result=rows(event_df.select('event_ts'),['event_ts'])
        self.assertEqual(result[0]['event_ts'],'2025-01-01T12:00:00Z')

    def test_session_boundary(self):
        records=[event(str(i),"u",BASE+timedelta(minutes=t),"app_open") for i,t in enumerate((0,30,61))]
        result=a.sessionize(self.canonical(records)).orderBy("event_ts").select("session_number").collect()
        self.assertEqual([r.session_number for r in result],[1,1,2])

    def test_funnel_order_and_item(self):
        def e(i,u,minute,kind,item):
            return event(i,u,BASE+timedelta(minutes=minute),kind,item_id=item,cents=100 if kind=="purchase" else 0)
        records=[e("a1","a",1,"view_item","i"),e("a2","a",2,"add_to_cart","j"),e("a3","a",3,"purchase","j"),
                 e("b1","b",1,"view_item","i"),e("b2","b",2,"add_to_cart","i"),e("b3","b",3,"purchase","i"),
                 e("c1","c",1,"view_item","i"),e("c2","c",2,"purchase","i"),e("c3","c",3,"add_to_cart","i")]
        se=a.sessionize(self.canonical(records))
        result=a.ordered_funnel(se,a.sessions(se)).select("user_id","viewed","carted","converted").collect()
        self.assertEqual({r.user_id:(r.viewed,r.carted,r.converted) for r in result},
                         {"a":(1,0,0),"b":(1,1,1),"c":(1,1,0)})

    def test_experiment_user_grain_and_attribution(self):
        def expose(i,u,var,t=0):
            return event(i,u,BASE+timedelta(minutes=t),"experiment_exposure",experiment="test",variant=var)
        def purchase(i,u,t,cents):
            return event(i,u,BASE+timedelta(minutes=t),"purchase",item_id="i",cents=cents)
        records=[expose("a","u1","A"),expose("b","u1","A",1),
                 purchase("pre","u1",-10,100),purchase("post","u1",5,250),
                 purchase("boundary","u1",1440,100),expose("c","u2","B"),
                 expose("d","u3","A"),expose("e","u3","B",1),purchase("x","u3",5,500),expose("immature","u4","B",1000)]
        exposures,attribution=a.experiment_users(self.canonical(records))
        users={r.user_id:(r.purchases,r.attributed_revenue_cents) for r in attribution.collect()}
        self.assertEqual(users,{"u1":(1,250),"u2":(0,0)})
        self.assertEqual(exposures.filter("variants_seen>1").count(),1)


if __name__=="__main__":unittest.main()
