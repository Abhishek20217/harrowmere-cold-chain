from config import sns, cloudwatch, SNS_TOPIC_ARN

METRIC_NAMES = {
    "processed": "EventsProcessed",
    "duplicates": "DuplicateEvents",
    "late_events": "LateEvents",
    "sensor_faults": "SensorFaults",
    "alerts_raised": "AlertsRaised",
    "critical_alerts": "CriticalAlerts",
    "unknown_shipment": "UnknownShipment",
}


def send_critical_email(event, shipment, excursion_start, peak_temp, elapsed_min):
    subject = "CRITICAL excursion " + shipment["shipment_id"] + " on " + event["vehicle_id"]
    lines = [
        "Harrowmere Cold Chain - CRITICAL temperature excursion",
        "",
        "Shipment        : " + shipment["shipment_id"],
        "Vehicle         : " + event["vehicle_id"],
        "Customer        : " + shipment["customer_id"],
        "Product category: " + shipment["product_category"],
        "Allowed band    : " + str(shipment["temp_min_c"]) + " to " + str(shipment["temp_max_c"]) + " C",
        "Excursion start : " + excursion_start,
        "Minutes outside : " + str(round(elapsed_min, 1)) + " (limit " + str(shipment["max_excursion_minutes"]) + ")",
        "Peak reading    : " + str(peak_temp) + " C",
        "Stock value     : GBP " + str(shipment["stock_value_gbp"]),
        "",
        "Action: shipment status set to QUARANTINE. Control room to contact the driver now.",
    ]
    sns.publish(TopicArn=SNS_TOPIC_ARN, Subject=subject[:100], Message="\n".join(lines))


def publish_metrics(counts, latencies):
    metric_data = []
    for key, metric_name in METRIC_NAMES.items():
        metric_data.append({"MetricName": metric_name, "Value": counts[key], "Unit": "Count"})
    if latencies:
        metric_data.append({"MetricName": "DetectionLatencySeconds", "Value": max(latencies), "Unit": "Seconds"})
    cloudwatch.put_metric_data(Namespace="HarrowmereColdChain", MetricData=metric_data)