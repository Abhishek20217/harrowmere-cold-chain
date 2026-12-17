import time

from boto3.dynamodb.conditions import Attr
from botocore.exceptions import ClientError

from config import shipments_table, dedup_table, DEDUP_TTL_SECONDS


def load_shipments():
    shipments = {}
    response = shipments_table.scan()
    for item in response["Items"]:
        shipments[item["shipment_id"]] = item
    while "LastEvaluatedKey" in response:
        response = shipments_table.scan(ExclusiveStartKey=response["LastEvaluatedKey"])
        for item in response["Items"]:
            shipments[item["shipment_id"]] = item
    print("Loaded " + str(len(shipments)) + " shipments")
    return shipments


def is_duplicate(event_id):
    response = dedup_table.get_item(Key={"event_id": event_id})
    return "Item" in response


def mark_processed(event_id):
    expire_at = int(time.time()) + DEDUP_TTL_SECONDS
    try:
        dedup_table.put_item(
            Item={"event_id": event_id, "expire_at": expire_at},
            ConditionExpression=Attr("event_id").not_exists(),
        )
    except ClientError as error:
        if error.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise