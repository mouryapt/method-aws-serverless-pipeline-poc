"""
AWS Serverless Data Pipeline — Production Patterns POC
Models Lambda, SQS, DynamoDB, Step Functions, and pipeline monitoring
as they appear in production health-tech data engineering workloads.
"""

from __future__ import annotations

import hashlib
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------

class LambdaRuntime(Enum):
    PYTHON_3_11 = "python3.11"
    PYTHON_3_12 = "python3.12"
    NODEJS_20 = "nodejs20.x"


class MessageStatus(Enum):
    AVAILABLE = "available"
    IN_FLIGHT  = "in_flight"
    DELETED    = "deleted"
    DLQ        = "dlq"


class StepState(Enum):
    PENDING   = "pending"
    RUNNING   = "running"
    SUCCEEDED = "succeeded"
    FAILED    = "failed"
    SKIPPED   = "skipped"


class TriggerType(Enum):
    SQS         = "sqs"
    S3          = "s3"
    DYNAMODB    = "dynamodb_stream"
    SCHEDULE    = "schedule"
    APPSYNC     = "appsync"
    STEP_FUNCTION = "step_function"


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------

@dataclass
class SQSMessage:
    body: str
    message_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    receipt_handle: str = field(default_factory=lambda: str(uuid.uuid4()))
    receive_count: int = 0
    status: MessageStatus = MessageStatus.AVAILABLE
    attributes: Dict[str, str] = field(default_factory=dict)

    def to_event_record(self) -> Dict[str, Any]:
        return {
            "messageId": self.message_id,
            "receiptHandle": self.receipt_handle,
            "body": self.body,
            "attributes": {
                "ApproximateReceiveCount": str(self.receive_count),
                **self.attributes,
            },
        }


@dataclass
class DynamoDBItem:
    pk: str              # Partition key
    sk: str              # Sort key
    data: Dict[str, Any] = field(default_factory=dict)
    ttl: Optional[int] = None  # Unix timestamp for expiry
    version: int = 1

    def key(self) -> tuple:
        return (self.pk, self.sk)

    def is_expired(self) -> bool:
        if self.ttl is None:
            return False
        return int(time.time()) > self.ttl


@dataclass
class LambdaInvocation:
    function_name: str
    trigger: TriggerType
    event: Dict[str, Any]
    result: Optional[Any] = None
    error: Optional[str] = None
    duration_ms: float = 0.0
    billed_duration_ms: int = 0
    cold_start: bool = False


@dataclass
class StepFunctionsExecution:
    execution_arn: str
    state_machine_name: str
    status: StepState = StepState.PENDING
    input: Dict[str, Any] = field(default_factory=dict)
    output: Dict[str, Any] = field(default_factory=dict)
    steps_completed: List[str] = field(default_factory=list)
    error: Optional[str] = None


@dataclass
class CloudWatchAlarm:
    name: str
    metric: str
    threshold: float
    comparison: str   # "GreaterThanThreshold" | "LessThanThreshold"
    triggered: bool = False
    current_value: float = 0.0


# ---------------------------------------------------------------------------
# 1. LambdaFunction — event-driven processor with retry and DLQ routing
# ---------------------------------------------------------------------------

class LambdaFunction:
    """
    Simulates an AWS Lambda function with configurable handler,
    retry policy, concurrency limit, and dead-letter routing.
    """

    def __init__(
        self,
        name: str,
        handler: Callable[[Dict[str, Any]], Any],
        runtime: LambdaRuntime = LambdaRuntime.PYTHON_3_11,
        timeout_seconds: int = 30,
        memory_mb: int = 512,
        max_retries: int = 2,
        reserved_concurrency: Optional[int] = None,
    ):
        self.name = name
        self.handler = handler
        self.runtime = runtime
        self.timeout_seconds = timeout_seconds
        self.memory_mb = memory_mb
        self.max_retries = max_retries
        self.reserved_concurrency = reserved_concurrency

        self._active_invocations: int = 0
        self._invocation_log: List[LambdaInvocation] = []
        self._cold_start: bool = True   # First invocation is always cold
        self._error_count: int = 0
        self._dlq: Optional["SQSQueue"] = None

    def attach_dlq(self, queue: "SQSQueue") -> None:
        self._dlq = queue

    def invoke(
        self,
        event: Dict[str, Any],
        trigger: TriggerType = TriggerType.SCHEDULE,
    ) -> LambdaInvocation:
        """Invoke the Lambda function with retry logic."""
        if self.reserved_concurrency is not None:
            if self._active_invocations >= self.reserved_concurrency:
                raise RuntimeError(
                    f"Lambda {self.name}: concurrency limit {self.reserved_concurrency} reached"
                )

        cold = self._cold_start
        self._cold_start = False
        self._active_invocations += 1
        start = time.monotonic()

        invocation = LambdaInvocation(
            function_name=self.name,
            trigger=trigger,
            event=event,
            cold_start=cold,
        )

        last_error: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            try:
                result = self.handler(event)
                invocation.result = result
                break
            except Exception as exc:
                last_error = exc
                self._error_count += 1
                if attempt == self.max_retries:
                    invocation.error = str(exc)
                    # Route to DLQ if configured
                    if self._dlq is not None and trigger == TriggerType.SQS:
                        record = event.get("Records", [{}])[0]
                        self._dlq.send_message(
                            record.get("body", str(event)),
                            attributes={"DeadLetterReason": str(exc)},
                        )

        duration = (time.monotonic() - start) * 1000
        invocation.duration_ms = duration
        invocation.billed_duration_ms = max(1, int(duration / 100) * 100 + 100)

        self._active_invocations -= 1
        self._invocation_log.append(invocation)
        return invocation

    def invoke_with_sqs_batch(
        self, messages: List["SQSMessage"]
    ) -> List[LambdaInvocation]:
        """Process a batch of SQS messages, one invocation per message."""
        results = []
        for msg in messages:
            event = {"Records": [msg.to_event_record()]}
            results.append(self.invoke(event, TriggerType.SQS))
        return results

    @property
    def error_rate(self) -> float:
        if not self._invocation_log:
            return 0.0
        errors = sum(1 for inv in self._invocation_log if inv.error)
        return errors / len(self._invocation_log)

    @property
    def invocation_count(self) -> int:
        return len(self._invocation_log)

    @property
    def avg_duration_ms(self) -> float:
        if not self._invocation_log:
            return 0.0
        return sum(i.duration_ms for i in self._invocation_log) / len(self._invocation_log)


# ---------------------------------------------------------------------------
# 2. SQSQueue — message queue with visibility window and DLQ routing
# ---------------------------------------------------------------------------

class SQSQueue:
    """
    Simulates an AWS SQS queue with visibility timeout,
    max receive count enforcement, and dead-letter queue routing.
    """

    def __init__(
        self,
        name: str,
        visibility_timeout_seconds: int = 30,
        max_receive_count: int = 3,
        is_fifo: bool = False,
        dlq: Optional["SQSQueue"] = None,
    ):
        self.name = name
        self.visibility_timeout_seconds = visibility_timeout_seconds
        self.max_receive_count = max_receive_count
        self.is_fifo = is_fifo
        self.dlq = dlq

        self._messages: List[SQSMessage] = []
        self._sent_count: int = 0
        self._deleted_count: int = 0
        self._dlq_count: int = 0

    @property
    def queue_url(self) -> str:
        suffix = ".fifo" if self.is_fifo else ""
        return f"https://sqs.eu-west-2.amazonaws.com/123456789/{self.name}{suffix}"

    def send_message(
        self, body: str, attributes: Optional[Dict[str, str]] = None
    ) -> SQSMessage:
        msg = SQSMessage(body=body, attributes=attributes or {})
        self._messages.append(msg)
        self._sent_count += 1
        return msg

    def send_message_batch(self, bodies: List[str]) -> List[SQSMessage]:
        return [self.send_message(b) for b in bodies]

    def receive_messages(self, max_number: int = 1) -> List[SQSMessage]:
        """Return available messages and mark them as in-flight."""
        available = [
            m for m in self._messages if m.status == MessageStatus.AVAILABLE
        ]
        batch = available[:max_number]
        for msg in batch:
            msg.receive_count += 1
            msg.status = MessageStatus.IN_FLIGHT
            # Enforce max receive count → DLQ routing
            if msg.receive_count > self.max_receive_count:
                msg.status = MessageStatus.DLQ
                if self.dlq is not None:
                    self.dlq.send_message(msg.body, attributes={"SourceQueue": self.name})
                self._dlq_count += 1
        return [m for m in batch if m.status == MessageStatus.IN_FLIGHT]

    def delete_message(self, receipt_handle: str) -> bool:
        for msg in self._messages:
            if msg.receipt_handle == receipt_handle:
                msg.status = MessageStatus.DELETED
                self._deleted_count += 1
                return True
        return False

    def change_message_visibility(
        self, receipt_handle: str, new_timeout_seconds: int
    ) -> bool:
        for msg in self._messages:
            if msg.receipt_handle == receipt_handle and msg.status == MessageStatus.IN_FLIGHT:
                msg.attributes["VisibilityTimeout"] = str(new_timeout_seconds)
                return True
        return False

    def return_to_queue(self, receipt_handle: str) -> bool:
        """Return in-flight message back to available (simulates visibility timeout expiry)."""
        for msg in self._messages:
            if msg.receipt_handle == receipt_handle and msg.status == MessageStatus.IN_FLIGHT:
                msg.status = MessageStatus.AVAILABLE
                return True
        return False

    @property
    def approximate_number_of_messages(self) -> int:
        return sum(1 for m in self._messages if m.status == MessageStatus.AVAILABLE)

    @property
    def approximate_number_in_flight(self) -> int:
        return sum(1 for m in self._messages if m.status == MessageStatus.IN_FLIGHT)

    @property
    def dlq_message_count(self) -> int:
        return self._dlq_count


# ---------------------------------------------------------------------------
# 3. DynamoDBTable — single-table design with GSI and TTL
# ---------------------------------------------------------------------------

class DynamoDBTable:
    """
    Simulates a DynamoDB table with composite key, GSI query,
    TTL expiry, conditional writes, and DynamoDB Streams.
    """

    def __init__(
        self,
        table_name: str,
        partition_key: str = "PK",
        sort_key: str = "SK",
    ):
        self.table_name = table_name
        self.partition_key = partition_key
        self.sort_key = sort_key

        self._items: Dict[tuple, DynamoDBItem] = {}
        self._gsi_indexes: Dict[str, tuple] = {}   # gsi_name -> (pk_attr, sk_attr)
        self._stream_records: List[Dict[str, Any]] = []
        self._write_count: int = 0
        self._read_count: int = 0

    def add_gsi(self, gsi_name: str, pk_attr: str, sk_attr: str) -> None:
        self._gsi_indexes[gsi_name] = (pk_attr, sk_attr)

    def put_item(
        self,
        pk: str,
        sk: str,
        data: Dict[str, Any],
        ttl: Optional[int] = None,
        condition_not_exists: bool = False,
    ) -> DynamoDBItem:
        key = (pk, sk)
        if condition_not_exists and key in self._items:
            raise ValueError(
                f"ConditionalCheckFailedException: item ({pk}, {sk}) already exists"
            )
        existing = self._items.get(key)
        item = DynamoDBItem(pk=pk, sk=sk, data=data, ttl=ttl)
        if existing:
            item.version = existing.version + 1
            self._stream_records.append(
                {"event": "MODIFY", "old": existing, "new": item}
            )
        else:
            self._stream_records.append({"event": "INSERT", "new": item})
        self._items[key] = item
        self._write_count += 1
        return item

    def get_item(self, pk: str, sk: str) -> Optional[DynamoDBItem]:
        self._read_count += 1
        item = self._items.get((pk, sk))
        if item and item.is_expired():
            del self._items[(pk, sk)]
            return None
        return item

    def delete_item(self, pk: str, sk: str) -> bool:
        key = (pk, sk)
        if key in self._items:
            item = self._items.pop(key)
            self._stream_records.append({"event": "REMOVE", "old": item})
            self._write_count += 1
            return True
        return False

    def query(
        self,
        pk: str,
        sk_prefix: Optional[str] = None,
        gsi_name: Optional[str] = None,
        gsi_pk_value: Optional[str] = None,
    ) -> List[DynamoDBItem]:
        """Query items by PK (and optional SK prefix), or by GSI."""
        self._read_count += 1
        # Purge expired items first
        expired = [k for k, v in self._items.items() if v.is_expired()]
        for k in expired:
            del self._items[k]

        if gsi_name and gsi_pk_value:
            if gsi_name not in self._gsi_indexes:
                raise ValueError(f"GSI '{gsi_name}' not defined on table '{self.table_name}'")
            gsi_pk_attr, _ = self._gsi_indexes[gsi_name]
            return [
                item for item in self._items.values()
                if item.data.get(gsi_pk_attr) == gsi_pk_value
            ]

        results = [
            item for (p, s), item in self._items.items()
            if p == pk and (sk_prefix is None or s.startswith(sk_prefix))
        ]
        return sorted(results, key=lambda i: i.sk)

    def update_item(
        self, pk: str, sk: str, updates: Dict[str, Any]
    ) -> Optional[DynamoDBItem]:
        item = self._items.get((pk, sk))
        if item is None:
            return None
        item.data.update(updates)
        item.version += 1
        self._stream_records.append({"event": "MODIFY", "new": item})
        self._write_count += 1
        return item

    def consume_stream(self) -> List[Dict[str, Any]]:
        """Drain all buffered stream records (DynamoDB Streams)."""
        records = list(self._stream_records)
        self._stream_records.clear()
        return records

    @property
    def item_count(self) -> int:
        return len(self._items)

    @property
    def total_writes(self) -> int:
        return self._write_count

    @property
    def total_reads(self) -> int:
        return self._read_count


# ---------------------------------------------------------------------------
# 4. StepFunctionsPipeline — state machine orchestration
# ---------------------------------------------------------------------------

@dataclass
class PipelineStep:
    name: str
    handler: Callable[[Dict[str, Any]], Dict[str, Any]]
    retry_attempts: int = 2
    catch_errors: bool = True
    parallel: bool = False   # If True, can run concurrently with other parallel steps


class StepFunctionsPipeline:
    """
    Simulates an AWS Step Functions state machine with sequential
    and parallel step execution, retry logic, and catch/error handling.
    """

    def __init__(self, name: str):
        self.name = name
        self._steps: List[PipelineStep] = []
        self._executions: List[StepFunctionsExecution] = []

    def add_step(self, step: PipelineStep) -> "StepFunctionsPipeline":
        self._steps.append(step)
        return self

    def start_execution(
        self, input_data: Dict[str, Any]
    ) -> StepFunctionsExecution:
        execution_arn = (
            f"arn:aws:states:eu-west-2:123456789:execution:{self.name}:"
            f"{str(uuid.uuid4())[:8]}"
        )
        execution = StepFunctionsExecution(
            execution_arn=execution_arn,
            state_machine_name=self.name,
            status=StepState.RUNNING,
            input=input_data,
        )

        current_data = dict(input_data)

        # Group steps: sequential by default, parallel grouped together
        sequential_groups = self._group_steps()

        for group in sequential_groups:
            if len(group) == 1:
                # Sequential step
                step = group[0]
                step_result = self._execute_step(step, current_data)
                if step_result.get("__error__"):
                    execution.status = StepState.FAILED
                    execution.error = step_result["__error__"]
                    self._executions.append(execution)
                    return execution
                execution.steps_completed.append(step.name)
                current_data.update(step_result)
            else:
                # Parallel branch — run all, merge outputs
                merged: Dict[str, Any] = {}
                for step in group:
                    step_result = self._execute_step(step, current_data)
                    if step_result.get("__error__"):
                        execution.status = StepState.FAILED
                        execution.error = step_result["__error__"]
                        self._executions.append(execution)
                        return execution
                    merged.update(step_result)
                    execution.steps_completed.append(step.name)
                current_data.update(merged)

        execution.status = StepState.SUCCEEDED
        execution.output = current_data
        self._executions.append(execution)
        return execution

    def _execute_step(
        self, step: PipelineStep, data: Dict[str, Any]
    ) -> Dict[str, Any]:
        last_error = None
        for attempt in range(step.retry_attempts + 1):
            try:
                return step.handler(data)
            except Exception as exc:
                last_error = exc
                if not step.catch_errors:
                    return {"__error__": str(exc)}
        return {"__error__": str(last_error)}

    def _group_steps(self) -> List[List[PipelineStep]]:
        """Group consecutive parallel steps together; sequential steps are singletons."""
        groups: List[List[PipelineStep]] = []
        i = 0
        while i < len(self._steps):
            if self._steps[i].parallel:
                group = [self._steps[i]]
                i += 1
                while i < len(self._steps) and self._steps[i].parallel:
                    group.append(self._steps[i])
                    i += 1
                groups.append(group)
            else:
                groups.append([self._steps[i]])
                i += 1
        return groups

    @property
    def execution_history(self) -> List[StepFunctionsExecution]:
        return list(self._executions)

    @property
    def success_rate(self) -> float:
        if not self._executions:
            return 0.0
        succeeded = sum(
            1 for e in self._executions if e.status == StepState.SUCCEEDED
        )
        return succeeded / len(self._executions)


# ---------------------------------------------------------------------------
# 5. PipelineMonitor — CloudWatch-style metrics and alarming
# ---------------------------------------------------------------------------

class PipelineMonitor:
    """
    Simulates CloudWatch metrics collection and alarm evaluation
    for a serverless data pipeline (Lambda, SQS, DynamoDB).
    """

    def __init__(self, pipeline_name: str):
        self.pipeline_name = pipeline_name
        self._metrics: Dict[str, List[float]] = {}
        self._alarms: List[CloudWatchAlarm] = []

    def record_metric(self, metric_name: str, value: float) -> None:
        if metric_name not in self._metrics:
            self._metrics[metric_name] = []
        self._metrics[metric_name].append(value)
        self._evaluate_alarms(metric_name, value)

    def record_lambda_metrics(self, invocation: LambdaInvocation) -> None:
        self.record_metric("Lambda/Invocations", 1)
        self.record_metric("Lambda/Duration", invocation.duration_ms)
        if invocation.error:
            self.record_metric("Lambda/Errors", 1)
        else:
            self.record_metric("Lambda/Errors", 0)

    def record_sqs_metrics(self, queue: SQSQueue) -> None:
        self.record_metric(
            "SQS/ApproximateNumberOfMessagesVisible",
            queue.approximate_number_of_messages,
        )
        self.record_metric(
            "SQS/ApproximateNumberOfMessagesNotVisible",
            queue.approximate_number_in_flight,
        )

    def record_dynamodb_metrics(self, table: DynamoDBTable) -> None:
        self.record_metric("DynamoDB/ConsumedWriteCapacityUnits", table.total_writes)
        self.record_metric("DynamoDB/ConsumedReadCapacityUnits", table.total_reads)

    def add_alarm(
        self,
        name: str,
        metric: str,
        threshold: float,
        comparison: str = "GreaterThanThreshold",
    ) -> CloudWatchAlarm:
        alarm = CloudWatchAlarm(
            name=name,
            metric=metric,
            threshold=threshold,
            comparison=comparison,
        )
        self._alarms.append(alarm)
        return alarm

    def _evaluate_alarms(self, metric_name: str, value: float) -> None:
        for alarm in self._alarms:
            if alarm.metric != metric_name:
                continue
            alarm.current_value = value
            if alarm.comparison == "GreaterThanThreshold":
                alarm.triggered = value > alarm.threshold
            elif alarm.comparison == "LessThanThreshold":
                alarm.triggered = value < alarm.threshold
            elif alarm.comparison == "GreaterThanOrEqualToThreshold":
                alarm.triggered = value >= alarm.threshold
            elif alarm.comparison == "LessThanOrEqualToThreshold":
                alarm.triggered = value <= alarm.threshold

    def get_metric_statistics(self, metric_name: str) -> Dict[str, float]:
        values = self._metrics.get(metric_name, [])
        if not values:
            return {"count": 0, "sum": 0.0, "min": 0.0, "max": 0.0, "average": 0.0}
        return {
            "count": len(values),
            "sum": sum(values),
            "min": min(values),
            "max": max(values),
            "average": sum(values) / len(values),
        }

    @property
    def triggered_alarms(self) -> List[CloudWatchAlarm]:
        return [a for a in self._alarms if a.triggered]

    @property
    def healthy(self) -> bool:
        return len(self.triggered_alarms) == 0
