"""Generate request flow diagram for Event-Driven Data Platform."""

import os
from diagrams import Diagram, Edge
from diagrams.onprem.client import Client
from diagrams.aws.network import APIGateway
from diagrams.aws.compute import Lambda
from diagrams.aws.integration import Eventbridge, SQS, StepFunctions
from diagrams.aws.analytics import KinesisDataStreams, GlueCrawlers, Athena
from diagrams.aws.database import Dynamodb
from diagrams.aws.storage import S3
from diagrams.aws.ml import Bedrock

# Output path relative to project root
script_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(script_dir)
output_dir = os.path.join(project_root, "docs", "architecture")
os.makedirs(output_dir, exist_ok=True)
output_path = os.path.join(output_dir, "request-flow")

with Diagram(
    "Request Flow — Event-Driven Data Platform",
    filename=output_path,
    show=False,
    direction="LR",
    graph_attr={"dpi": "150", "bgcolor": "white"},
):
    client = Client("E-commerce\nClient")
    apigw = APIGateway("API Gateway")
    ingest_lambda = Lambda("Lambda\n(Ingestion)")
    eventbridge = Eventbridge("EventBridge\n(Event Bus)")
    sqs = SQS("SQS\n(Order Queue)")
    kinesis = KinesisDataStreams("Kinesis\n(Real-time)")
    step_fn = StepFunctions("Step Functions\n(Orchestration)")
    agg_lambda = Lambda("Lambda\n(Aggregation)")
    dynamodb = Dynamodb("DynamoDB")
    s3 = S3("S3\n(Data Lake)")
    glue = GlueCrawlers("Glue")
    athena = Athena("Athena")
    bedrock = Bedrock("Bedrock\n(AI/RAG)")

    # Main ingestion path
    client >> Edge(color="blue") >> apigw >> Edge(color="blue") >> ingest_lambda

    # Event routing
    ingest_lambda >> Edge(color="orange") >> eventbridge

    # Order path
    eventbridge >> Edge(color="green", label="Order Events") >> sqs
    sqs >> Edge(color="green", label="Order Workflow") >> step_fn
    step_fn >> Edge(color="green", label="Order State") >> dynamodb

    # Analytics path
    eventbridge >> Edge(color="purple", label="Analytics Events") >> kinesis
    kinesis >> Edge(color="purple") >> agg_lambda
    agg_lambda >> Edge(color="orange", label="State Update") >> dynamodb

    # Data lake
    agg_lambda >> Edge(color="grey", style="dashed", label="Parquet Storage") >> s3
    kinesis >> Edge(color="grey", style="dashed") >> s3

    # Analytics query
    glue >> Edge(color="blue", label="Analytics Query") >> athena

    # AI path
    client >> Edge(color="blue", style="dashed", label="Natural Language → SQL") >> bedrock
