import os
import boto3

REGION = os.environ.get("AWS_REGION", "eu-north-1")
SNS_TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]

DOOR_OPEN_ALERT_MINUTES = 5
SENSOR_FAULT_LOW = -90.0
SENSOR_FAULT_HIGH = 60.0
DEDUP_TTL_SECONDS = 2 * 24 * 3600

dynamodb = boto3.resource("dynamodb", region_name=REGION)
sns = boto3.client("sns", region_name=REGION)
cloudwatch = boto3.client("cloudwatch", region_name=REGION)

shipments_table = dynamodb.Table("hcc_shipments")
state_table = dynamodb.Table("hcc_vehicle_state")
dedup_table = dynamodb.Table("hcc_event_dedup")
alerts_table = dynamodb.Table("hcc_alerts")