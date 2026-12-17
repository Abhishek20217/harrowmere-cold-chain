from config import (state_table, alerts_table, shipments_table,
                    DOOR_OPEN_ALERT_MINUTES, SENSOR_FAULT_LOW, SENSOR_FAULT_HIGH)
from helpers import minutes_between, dec, now_iso, detection_latency_seconds
from store import is_duplicate, mark_processed
from notify import send_critical_email


def record_sensor_fault(event, state, counts):
    counts["sensor_faults"] += 1
    temp = event.get("compartment_temp_c")
    alerts_table.put_item(Item={
        "alert_id": "FAULT#" + event["event_id"],
        "alert_type": "SENSOR_FAULT",
        "severity": "INFO",
        "vehicle_id": event["vehicle_id"],
        "shipment_id": event["shipment_id"],
        "event_time": event["event_time"],
        "reading": "MISSING" if temp is None else str(temp),
        "detected_at": now_iso(),
    })
    state_table.put_item(Item=state)


def open_excursion(event, shipment, state, counts, latencies):
    temp = event["compartment_temp_c"]
    state["excursion_start"] = event["event_time"]
    state["peak_temp"] = dec(temp)
    state["critical_sent"] = False
    alerts_table.put_item(Item={
        "alert_id": "EXC#" + event["shipment_id"] + "#" + event["event_time"],
        "alert_type": "TEMP_EXCURSION",
        "severity": "WARNING",
        "status": "OPEN",
        "vehicle_id": event["vehicle_id"],
        "shipment_id": event["shipment_id"],
        "product_category": shipment["product_category"],
        "excursion_start": event["event_time"],
        "first_reading": dec(temp),
        "peak_temp": dec(temp),
        "detected_at": now_iso(),
    })
    counts["alerts_raised"] += 1
    latency = detection_latency_seconds(event)
    if latency is not None:
        latencies.append(latency)


def update_peak(temp, temp_min, temp_max, state):
    peak = float(state["peak_temp"])
    if temp > temp_max and temp > peak:
        state["peak_temp"] = dec(temp)
    if temp < temp_min and temp < peak:
        state["peak_temp"] = dec(temp)


def escalate_to_critical(event, shipment, state, counts, elapsed):
    shipment_id = event["shipment_id"]
    alerts_table.update_item(
        Key={"alert_id": "EXC#" + shipment_id + "#" + state["excursion_start"]},
        UpdateExpression="SET severity = :s, critical_at = :c, peak_temp = :p",
        ExpressionAttributeValues={":s": "CRITICAL", ":c": event["event_time"], ":p": state["peak_temp"]},
    )
    shipments_table.update_item(
        Key={"shipment_id": shipment_id},
        UpdateExpression="SET shipment_status = :q, quarantined_at = :t",
        ExpressionAttributeValues={":q": "QUARANTINE", ":t": event["event_time"]},
    )
    send_critical_email(event, shipment, state["excursion_start"], state["peak_temp"], elapsed)
    state["critical_sent"] = True
    counts["critical_alerts"] += 1


def close_excursion(shipment_id, state):
    duration = minutes_between(state["excursion_start"], state["last_out_time"]) + 1
    alerts_table.update_item(
        Key={"alert_id": "EXC#" + shipment_id + "#" + state["excursion_start"]},
        UpdateExpression="SET #st = :closed, excursion_end = :e, duration_min = :d, peak_temp = :p",
        ExpressionAttributeNames={"#st": "status"},
        ExpressionAttributeValues={":closed": "CLOSED", ":e": state["last_out_time"],
                                   ":d": dec(duration), ":p": state["peak_temp"]},
    )
    for key in ["excursion_start", "last_out_time", "peak_temp", "critical_sent"]:
        state.pop(key, None)


def check_door(event, state, counts):
    if int(event.get("door_open") or 0) == 1:
        if not state.get("door_open_since"):
            state["door_open_since"] = event["event_time"]
            state["door_alerted"] = False
        door_minutes = minutes_between(state["door_open_since"], event["event_time"])
        if door_minutes >= DOOR_OPEN_ALERT_MINUTES and not state.get("door_alerted"):
            alerts_table.put_item(Item={
                "alert_id": "DOOR#" + event["shipment_id"] + "#" + state["door_open_since"],
                "alert_type": "DOOR_OPEN_LONG",
                "severity": "WARNING",
                "vehicle_id": event["vehicle_id"],
                "shipment_id": event["shipment_id"],
                "door_open_since": state["door_open_since"],
                "event_time": event["event_time"],
                "detected_at": now_iso(),
            })
            state["door_alerted"] = True
            counts["alerts_raised"] += 1
    else:
        state.pop("door_open_since", None)
        state.pop("door_alerted", None)


def process_event(event, shipments, counts, latencies):
    event_id = event["event_id"]
    vehicle_id = event["vehicle_id"]
    shipment_id = event["shipment_id"]
    event_time = event["event_time"]
    temp = event.get("compartment_temp_c")

    # R6 duplicates
    if is_duplicate(event_id):
        counts["duplicates"] += 1
        return

    shipment = shipments.get(shipment_id)
    if shipment is None:
        counts["unknown_shipment"] += 1
        mark_processed(event_id)
        return

    state = state_table.get_item(Key={"vehicle_id": vehicle_id}).get("Item", {})

    # R7 late readings
    if state.get("last_event_time") and event_time <= state["last_event_time"]:
        counts["late_events"] += 1
        mark_processed(event_id)
        return

    # R8 new shipment on this truck
    if state.get("shipment_id") != shipment_id:
        state = {"vehicle_id": vehicle_id, "shipment_id": shipment_id}

    state["last_event_time"] = event_time
    counts["processed"] += 1

    # R5 sensor fault
    if temp is None or temp <= SENSOR_FAULT_LOW or temp >= SENSOR_FAULT_HIGH:
        record_sensor_fault(event, state, counts)
        mark_processed(event_id)
        return

    temp_min = float(shipment["temp_min_c"])
    temp_max = float(shipment["temp_max_c"])
    tolerance = float(shipment["max_excursion_minutes"])

    # R1 to R3 temperature excursions
    if temp < temp_min or temp > temp_max:
        if not state.get("excursion_start"):
            open_excursion(event, shipment, state, counts, latencies)
        else:
            update_peak(temp, temp_min, temp_max, state)
        state["last_out_time"] = event_time
        elapsed = minutes_between(state["excursion_start"], event_time)
        if elapsed >= tolerance and not state.get("critical_sent"):
            escalate_to_critical(event, shipment, state, counts, elapsed)
    elif state.get("excursion_start"):
        close_excursion(shipment_id, state)

    # R4 door open too long
    check_door(event, state, counts)

    state_table.put_item(Item=state)
    mark_processed(event_id)