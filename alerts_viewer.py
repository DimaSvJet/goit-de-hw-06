from kafka import KafkaConsumer
from configs import kafka_config
import json
import time

consumer = KafkaConsumer(
    "alerts_out",
    bootstrap_servers=kafka_config["bootstrap_servers"],
    security_protocol=kafka_config["security_protocol"],
    sasl_mechanism=kafka_config["sasl_mechanism"],
    sasl_plain_username=kafka_config["username"],
    sasl_plain_password=kafka_config["password"],
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    group_id=f"alerts_viewer_{int(time.time())}"
)

try:
    for m in consumer:
        print(json.dumps(m.value, ensure_ascii=False, indent=2))
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
