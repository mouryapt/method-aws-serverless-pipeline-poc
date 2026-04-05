# method-aws-serverless-pipeline-poc

**AWS Serverless Data Pipeline POC** — Production serverless patterns for health-tech data engineering using Lambda, SQS, DynamoDB, Step Functions, and CloudWatch-style monitoring.

Models production AWS serverless architecture for data pipeline workloads — event-driven Lambda processing, SQS dead-letter handling, DynamoDB single-table design, Step Functions orchestration, and pipeline health monitoring.

---

## What This Demonstrates

| Pattern | Implementation |
|---------|---------------|
| Event-driven Lambda processing | `LambdaFunction` — configurable handler, retry policy, concurrency limit, DLQ routing |
| SQS queue management | `SQSQueue` — visibility window, max receive count, dead-letter routing, FIFO support |
| DynamoDB single-table design | `DynamoDBTable` — composite key, GSI queries, TTL expiry, DynamoDB Streams, conditional writes |
| Step Functions orchestration | `StepFunctionsPipeline` — sequential/parallel steps, retry logic, catch/error handling |
| CloudWatch-style monitoring | `PipelineMonitor` — metric collection, alarm evaluation, pipeline health status |

---

## Architecture

```
SQS Ingestion Queue
  SQSQueue  →  SQSMessage (visibility window, DLQ routing on max receive count)
       |
  Lambda Processor
  LambdaFunction  →  LambdaInvocation (retry, cold start, DLQ on failure)
       |
  DynamoDB State Store
  DynamoDBTable  →  DynamoDBItem (composite key, GSI, TTL, Streams)
       |
  Step Functions Orchestration
  StepFunctionsPipeline  →  StepFunctionsExecution (sequential + parallel steps)
       |
  Pipeline Monitor
  PipelineMonitor  →  CloudWatchAlarm (metric thresholds, health status)
```

---

## Running Tests

```bash
pip install pytest
pytest tests/ -q -p no:asyncio
```

All 53 tests pass.

---

## Production Mapping

| POC Component | Production Equivalent |
|--------------|----------------------|
| `LambdaFunction` | AWS Lambda (Python 3.11/3.12 runtime) |
| `SQSQueue` | AWS SQS Standard / FIFO Queue |
| `DynamoDBTable` | AWS DynamoDB (on-demand capacity) |
| `StepFunctionsPipeline` | AWS Step Functions (Express / Standard workflows) |
| `PipelineMonitor` | Amazon CloudWatch Metrics + Alarms |
| Dead-letter routing | SQS DLQ + Lambda `destinationConfig.onFailure` |
| DynamoDB Streams | `DynamoDBTable.consume_stream()` → AWS Lambda DynamoDB Stream trigger |
