"""로컬 MQTT 표본을 Kafka에 중계하고 TimescaleDB에 중복 없이 적재한다."""
import json,time,threading,uuid
import paho.mqtt.client as mqtt
from confluent_kafka import Producer,Consumer
from confluent_kafka.admin import AdminClient,NewTopic
from sensor import sample,reconcile


def pump(db,count=3000):
    """QoS 1 중복 및 역순 재전송을 주입하고 저장된 순번을 재검증한다."""
    topic="factory.samples"
    # 구독 전에 토픽 생성을 확인한다. 임의 자동 생성에 의존하지 않는다.
    admin=AdminClient({"bootstrap.servers":"broker:9092"})
    admin.create_topics([NewTopic(topic,num_partitions=1,replication_factor=1)])[topic].result(30)
    sent=Producer({"bootstrap.servers":"broker:9092","enable.idempotence":True})
    read=Consumer({"bootstrap.servers":"broker:9092","group.id":str(uuid.uuid4()),
                   "auto.offset.reset":"earliest","enable.auto.commit":False})
    read.subscribe([topic])
    source=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    relay=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    ready=threading.Event()
    errors=[]
    relay.on_subscribe=lambda *args:ready.set()

    def forward(client,userdata,message):
        """설비 키로 분배하고 브로커 승인이 끝난 뒤 MQTT ACK를 보낸다."""
        def ack(err,record):
            if err:
                errors.append(str(err))
            else:
                client.ack(message.mid,message.qos)
        sent.produce(topic,value=message.payload,key=b"roast",on_delivery=ack)
        sent.poll(0)

    relay.manual_ack_set(True)
    relay.on_message=forward
    relay.connect("mqtt")
    relay.subscribe("plant/roast",qos=1)
    relay.loop_start()
    source.max_inflight_messages_set(200)
    source.connect("mqtt")
    source.loop_start()
    try:
        assert ready.wait(10)
        order=[i for i in range(1,count+1) if i!=8]+[8,8]
        start=time.monotonic()
        for n in order:
            msg=source.publish("plant/roast",json.dumps(sample(0,n)),qos=1)
        msg.wait_for_publish(15)
        rows=[]
        while len(rows)<len(order) and time.monotonic()-start<55:
            sent.poll(.01)
            for item in read.consume(500,timeout=.1):
                if item.error():
                    raise RuntimeError(str(item.error()))
                rows.append(json.loads(item.value()))
        assert sent.flush(5)==0 and not errors
        report=reconcile(rows,count)
        assert not report["missing"] and report["late"]>=1 and report["duplicates"]>=1
        # 고정 시각은 재생할 때마다 같은 관측을 가리킨다.
        with db.transaction(),db.cursor() as cur:
            cur.execute("create temp table stage(n int,t int,v real,h int,p int) on commit drop")
            with cur.copy("copy stage from stdin") as cp:
                for row in rows:
                    cp.write_row(row)
            cur.execute("""insert into telemetry
                select timestamptz '2026-01-01 09:00:00+09'+n*interval '1 millisecond',
                       'roast',n,t,v,h,p from stage on conflict do nothing""")
            cur.execute("select count(*) from telemetry")
            assert cur.fetchone()[0]==count
        read.commit(asynchronous=False)
        return len(rows),round(time.monotonic()-start,3)
    finally:
        for client in (relay,source):
            client.disconnect()
            client.loop_stop()
        read.close()
