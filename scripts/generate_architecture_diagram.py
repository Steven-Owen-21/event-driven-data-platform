"""Generate architecture diagram for Event-Driven Data Platform."""

import os
from diagrams import Diagram, Cluster, Edge
from diagrams.aws.integration import Eventbridge, SQS, StepFunctions, SNS
from diagrams.aws.analytics import KinesisDataStreams, GlueCrawlers, Athena
from diagrams.aws.ml import Bedrock
from diagrams.aws.compute import Lambda
from diagrams.aws.database import Dynamodb
from diagrams.aws.storage import S3
from diagrams.aws.network import APIGateway

# Output path relative to project root
script_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(script_dir)
output_dir = os.path.join(project_root, "docs", "architecture")
os.makedirs(output_dir, exist_ok=True)
output_path = os.path.join(output_dir, "architecture")

with Diagram(
    "Event-Driven Data Platform",
    filename=output_path,
    show=False,
    direction="TB",
    graph_attr={"dpi": "150", "bgcolor": "white"},
):
    with Cluster("Event Producers"):
        producers = [
            Lambda("Order Service"),
            Lambda("Payment Service"),
            Lambda("Inventory Service"),
        ]

    with Cluster("Event Bus Layer"):
        eventbridge = Eventbridge("EventBridge\nCentral Bus")

    with Cluster("Queue Layer"):
        sqs_orders = SQS("Orders Queue")
        sqs_payments = SQS("Payments Queue")
        sqs_shipments = SQS("Shipments Queue")
        dlq = SQS("Dead Letter\nQueues")

    with Cluster("Compute Layer"):
        consumers = Lambda("SQS Consumers")
        step_fn = StepFunctions("Order\nOrchestration")

    with Cluster("Streaming Layer"):
        kinesis = KinesisDataStreams("Kinesis\nData Stream")
        stream_lambda = Lambda("Stream\nProcessor")
        dynamodb = Dynamodb("Real-Time\nMetrics")

    with Cluster("Data Lake & Analytics"):
        s3_lake = S3("S3 Data Lake\nParquet/Partitioned")
        glue = GlueCrawlers("Glue\nCrawlers")
        athena = Athena("Athena\nWorkgroup")

    with Cluster("AI Layer"):
        apigw = APIGateway("API Gateway")
        ai_lambda = Lambda("AI Query\nService")
        bedrock = Bedrock("Bedrock\nClaude RAG")

    with Cluster("Notifications"):
        sns = SNS("SNS\nAlerts")

    # Event flow
    for p in producers:
        p >> eventbridge

    eventbridge >> sqs_orders
    eventbridge >> sqs_payments
    eventbridge >> sqs_shipments

    sqs_orders >> consumers
    sqs_payments >> consumers
    sqs_shipments >> consumers

    # DLQ
    sqs_orders >> Edge(style="dashed", color="red") >> dlq
    sqs_payments >> Edge(style="dashed", color="red") >> dlq
    sqs_shipments >> Edge(style="dashed", color="red") >> dlq

    # Processing paths
    consumers >> step_fn
    consumers >> s3_lake

    # Streaming path
    s3_lake >> kinesis >> stream_lambda >> dynamodb

    # Analytics path
    s3_lake >> glue >> athena

    # AI path
    apigw >> ai_lambda >> bedrock
    ai_lambda >> athena

    # Notifications
    consumers >> sns
