import base64
import json
from store import load_shipments
from rules import process_event
from notify import publish_metrics
SHIPMENTS = {}

def lambda_handler(event, context):
    if not SHIPMENTS:
        SHIPMENTS.update(load_shipments())

    counts = {"processed": 0, "duplicates": 0, "late_events": 0, "sensor_faults": 0,
              "alerts_raised": 0, "critical_alerts": 0, "unknown_shipment": 0}
    latencies = []
    failures = []

    for record in event["Records"]:
        sequence_number = record["kinesis"]["sequenceNumber"]
        try:
            payload = base64.b64decode(record["kinesis"]["data"]).decode("utf-8")
            telemetry = json.loads(payload)
            process_event(telemetry, SHIPMENTS, counts, latencies)
        except Exception as error:
            print("Failed record " + sequence_number + ": " + str(error))
            failures.append({"itemIdentifier": sequence_number})
            # stop here: Lambda retries from this record onward, so order per truck is kept
            break

    publish_metrics(counts, latencies)
    print(json.dumps({"batch_size": len(event["Records"]), **counts}))
    return {"batchItemFailures": failures}
