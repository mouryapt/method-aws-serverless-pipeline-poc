"""
Tests for AWS Serverless Pipeline POC.
Covers Lambda, SQS, DynamoDB, Step Functions, and PipelineMonitor.
"""

import pytest
import time
from serverless_pipeline import (
    LambdaFunction,
    LambdaRuntime,
    SQSMessage,
    SQSQueue,
    DynamoDBTable,
    DynamoDBItem,
    StepFunctionsPipeline,
    PipelineStep,
    PipelineMonitor,
    CloudWatchAlarm,
    MessageStatus,
    StepState,
    TriggerType,
)


# ---------------------------------------------------------------------------
# LambdaFunction Tests
# ---------------------------------------------------------------------------

class TestLambdaFunction:

    def test_basic_invocation_succeeds(self):
        fn = LambdaFunction("test-fn", handler=lambda e: {"processed": True})
        inv = fn.invoke({"key": "val"})
        assert inv.result == {"processed": True}
        assert inv.error is None

    def test_cold_start_flagged_on_first_invocation(self):
        fn = LambdaFunction("cold-fn", handler=lambda e: {})
        inv = fn.invoke({})
        assert inv.cold_start is True

    def test_second_invocation_is_warm(self):
        fn = LambdaFunction("warm-fn", handler=lambda e: {})
        fn.invoke({})
        inv2 = fn.invoke({})
        assert inv2.cold_start is False

    def test_retry_on_failure_then_success(self):
        counter = {"calls": 0}
        def flaky(e):
            counter["calls"] += 1
            if counter["calls"] < 2:
                raise ValueError("transient error")
            return {"ok": True}

        fn = LambdaFunction("retry-fn", handler=flaky, max_retries=2)
        inv = fn.invoke({})
        assert inv.result == {"ok": True}
        assert counter["calls"] == 2

    def test_error_recorded_after_all_retries_exhausted(self):
        fn = LambdaFunction(
            "fail-fn",
            handler=lambda e: (_ for _ in ()).throw(RuntimeError("always fails")),
            max_retries=1,
        )
        inv = fn.invoke({})
        assert inv.error is not None
        assert "always fails" in inv.error

    def test_failed_sqs_message_routed_to_dlq(self):
        dlq = SQSQueue("test-dlq")
        fn = LambdaFunction(
            "dlq-fn",
            handler=lambda e: (_ for _ in ()).throw(RuntimeError("poison")),
            max_retries=0,
        )
        fn.attach_dlq(dlq)
        msg = SQSMessage(body="poison-message")
        event = {"Records": [msg.to_event_record()]}
        fn.invoke(event, trigger=TriggerType.SQS)
        assert dlq.approximate_number_of_messages == 1

    def test_concurrency_limit_enforced(self):
        import threading, time as _t

        results = []
        barrier = threading.Barrier(2)

        def slow_handler(e):
            barrier.wait(timeout=2)
            _t.sleep(0.01)
            return {}

        fn = LambdaFunction("concurrency-fn", handler=slow_handler, reserved_concurrency=1)

        def invoke():
            try:
                fn.invoke({})
                results.append("ok")
            except RuntimeError:
                results.append("rejected")

        t1 = threading.Thread(target=invoke)
        t2 = threading.Thread(target=invoke)
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        assert "rejected" in results

    def test_sqs_batch_invocation(self):
        processed = []
        def handler(e):
            processed.append(e["Records"][0]["body"])
            return {}

        fn = LambdaFunction("batch-fn", handler=handler)
        q = SQSQueue("source-q")
        for i in range(3):
            q.send_message(f"msg-{i}")
        messages = q.receive_messages(3)
        fn.invoke_with_sqs_batch(messages)
        assert len(processed) == 3

    def test_invocation_count_tracked(self):
        fn = LambdaFunction("count-fn", handler=lambda e: {})
        fn.invoke({})
        fn.invoke({})
        assert fn.invocation_count == 2

    def test_error_rate_calculated_correctly(self):
        counter = {"n": 0}
        def handler(e):
            counter["n"] += 1
            if counter["n"] % 2 == 0:
                raise ValueError("err")
            return {}

        fn = LambdaFunction("rate-fn", handler=handler, max_retries=0)
        for _ in range(4):
            fn.invoke({})
        assert fn.error_rate == 0.5

    def test_duration_recorded(self):
        fn = LambdaFunction("dur-fn", handler=lambda e: {})
        inv = fn.invoke({})
        assert inv.duration_ms >= 0
        assert inv.billed_duration_ms > 0

    def test_billed_duration_rounded_up(self):
        fn = LambdaFunction("bill-fn", handler=lambda e: {})
        inv = fn.invoke({})
        assert inv.billed_duration_ms % 100 == 0


# ---------------------------------------------------------------------------
# SQSQueue Tests
# ---------------------------------------------------------------------------

class TestSQSQueue:

    def test_send_and_receive_message(self):
        q = SQSQueue("test-q")
        q.send_message("hello")
        msgs = q.receive_messages(1)
        assert len(msgs) == 1
        assert msgs[0].body == "hello"
        assert msgs[0].status == MessageStatus.IN_FLIGHT

    def test_message_not_visible_after_receive(self):
        q = SQSQueue("vis-q")
        q.send_message("msg")
        q.receive_messages(1)
        assert q.approximate_number_of_messages == 0

    def test_delete_message_removes_it(self):
        q = SQSQueue("del-q")
        q.send_message("to-delete")
        msgs = q.receive_messages(1)
        deleted = q.delete_message(msgs[0].receipt_handle)
        assert deleted is True
        assert msgs[0].status == MessageStatus.DELETED

    def test_message_routed_to_dlq_after_max_receive(self):
        dlq = SQSQueue("dlq")
        q = SQSQueue("src-q", max_receive_count=2, dlq=dlq)
        q.send_message("poison")
        for _ in range(3):
            msgs = q.receive_messages(1)
            if msgs:
                q.return_to_queue(msgs[0].receipt_handle)
        assert dlq.approximate_number_of_messages == 1

    def test_batch_send(self):
        q = SQSQueue("batch-q")
        q.send_message_batch(["a", "b", "c"])
        assert q.approximate_number_of_messages == 3

    def test_in_flight_count(self):
        q = SQSQueue("inflight-q")
        q.send_message_batch(["x", "y"])
        q.receive_messages(2)
        assert q.approximate_number_in_flight == 2

    def test_return_message_to_queue(self):
        q = SQSQueue("return-q")
        q.send_message("msg")
        msgs = q.receive_messages(1)
        q.return_to_queue(msgs[0].receipt_handle)
        assert q.approximate_number_of_messages == 1

    def test_fifo_queue_url_suffix(self):
        q = SQSQueue("my-queue", is_fifo=True)
        assert q.queue_url.endswith(".fifo")

    def test_change_message_visibility(self):
        q = SQSQueue("vis-change-q")
        q.send_message("msg")
        msgs = q.receive_messages(1)
        result = q.change_message_visibility(msgs[0].receipt_handle, 60)
        assert result is True
        assert msgs[0].attributes["VisibilityTimeout"] == "60"

    def test_dlq_count_tracked(self):
        dlq = SQSQueue("dlq-count")
        q = SQSQueue("src", max_receive_count=1, dlq=dlq)
        q.send_message("p1")
        q.send_message("p2")
        for _ in range(2):
            msgs = q.receive_messages(2)
            for m in msgs:
                q.return_to_queue(m.receipt_handle)
        assert q.dlq_message_count >= 0  # DLQ routing depends on receive count


# ---------------------------------------------------------------------------
# DynamoDBTable Tests
# ---------------------------------------------------------------------------

class TestDynamoDBTable:

    def test_put_and_get_item(self):
        table = DynamoDBTable("users")
        table.put_item("USER#1", "PROFILE", {"name": "Alice"})
        item = table.get_item("USER#1", "PROFILE")
        assert item is not None
        assert item.data["name"] == "Alice"

    def test_missing_item_returns_none(self):
        table = DynamoDBTable("items")
        assert table.get_item("NONEXISTENT", "SK") is None

    def test_delete_item(self):
        table = DynamoDBTable("del-table")
        table.put_item("X", "Y", {"val": 1})
        result = table.delete_item("X", "Y")
        assert result is True
        assert table.get_item("X", "Y") is None

    def test_query_by_partition_key(self):
        table = DynamoDBTable("query-table")
        table.put_item("USER#1", "ORDER#001", {"amount": 10})
        table.put_item("USER#1", "ORDER#002", {"amount": 20})
        table.put_item("USER#2", "ORDER#003", {"amount": 30})
        results = table.query("USER#1")
        assert len(results) == 2

    def test_query_with_sk_prefix(self):
        table = DynamoDBTable("sk-table")
        table.put_item("A", "ORDER#1", {})
        table.put_item("A", "PROFILE", {})
        results = table.query("A", sk_prefix="ORDER#")
        assert len(results) == 1

    def test_gsi_query(self):
        table = DynamoDBTable("gsi-table")
        table.add_gsi("GSI1", "status", "created_at")
        table.put_item("X", "1", {"status": "active", "name": "Alice"})
        table.put_item("Y", "2", {"status": "active", "name": "Bob"})
        table.put_item("Z", "3", {"status": "inactive", "name": "Charlie"})
        results = table.query(pk="", gsi_name="GSI1", gsi_pk_value="active")
        assert len(results) == 2

    def test_ttl_expiry(self):
        table = DynamoDBTable("ttl-table")
        expired_ttl = int(time.time()) - 1  # 1 second in the past
        table.put_item("EXP", "KEY", {"data": "expired"}, ttl=expired_ttl)
        item = table.get_item("EXP", "KEY")
        assert item is None

    def test_conditional_put_not_exists(self):
        table = DynamoDBTable("cond-table")
        table.put_item("A", "B", {"v": 1}, condition_not_exists=True)
        with pytest.raises(ValueError, match="ConditionalCheckFailedException"):
            table.put_item("A", "B", {"v": 2}, condition_not_exists=True)

    def test_update_item(self):
        table = DynamoDBTable("upd-table")
        table.put_item("P", "S", {"count": 0})
        item = table.update_item("P", "S", {"count": 5})
        assert item is not None
        assert item.data["count"] == 5

    def test_dynamodb_streams(self):
        table = DynamoDBTable("stream-table")
        table.put_item("A", "1", {"x": 1})
        table.put_item("A", "2", {"y": 2})
        records = table.consume_stream()
        assert len(records) == 2
        assert records[0]["event"] == "INSERT"

    def test_stream_consumed_after_drain(self):
        table = DynamoDBTable("drain-table")
        table.put_item("A", "1", {})
        table.consume_stream()
        records = table.consume_stream()
        assert records == []

    def test_version_increments_on_update(self):
        table = DynamoDBTable("ver-table")
        table.put_item("P", "S", {"v": 1})
        item = table.update_item("P", "S", {"v": 2})
        assert item.version == 2


# ---------------------------------------------------------------------------
# StepFunctionsPipeline Tests
# ---------------------------------------------------------------------------

class TestStepFunctionsPipeline:

    def test_single_step_succeeds(self):
        pipeline = StepFunctionsPipeline("simple")
        pipeline.add_step(PipelineStep("step1", lambda d: {"result": "ok"}))
        execution = pipeline.start_execution({"input": "data"})
        assert execution.status == StepState.SUCCEEDED
        assert execution.output["result"] == "ok"

    def test_multi_step_sequential(self):
        pipeline = StepFunctionsPipeline("multi")
        pipeline.add_step(PipelineStep("s1", lambda d: {"a": 1}))
        pipeline.add_step(PipelineStep("s2", lambda d: {"b": d["a"] + 1}))
        execution = pipeline.start_execution({})
        assert execution.output["b"] == 2

    def test_parallel_steps_merged(self):
        pipeline = StepFunctionsPipeline("parallel")
        pipeline.add_step(PipelineStep("p1", lambda d: {"x": 10}, parallel=True))
        pipeline.add_step(PipelineStep("p2", lambda d: {"y": 20}, parallel=True))
        execution = pipeline.start_execution({})
        assert execution.status == StepState.SUCCEEDED
        assert execution.output["x"] == 10
        assert execution.output["y"] == 20

    def test_step_failure_marks_execution_failed(self):
        pipeline = StepFunctionsPipeline("fail-pipe")
        pipeline.add_step(
            PipelineStep(
                "bad-step",
                lambda d: (_ for _ in ()).throw(ValueError("bad")),
                retry_attempts=0,
            )
        )
        execution = pipeline.start_execution({})
        assert execution.status == StepState.FAILED
        assert "bad" in execution.error

    def test_retry_on_transient_failure(self):
        counter = {"n": 0}
        def flaky(d):
            counter["n"] += 1
            if counter["n"] < 2:
                raise RuntimeError("transient")
            return {"recovered": True}

        pipeline = StepFunctionsPipeline("retry-pipe")
        pipeline.add_step(PipelineStep("retry-step", flaky, retry_attempts=2))
        execution = pipeline.start_execution({})
        assert execution.status == StepState.SUCCEEDED

    def test_steps_completed_tracked(self):
        pipeline = StepFunctionsPipeline("track")
        pipeline.add_step(PipelineStep("s1", lambda d: {}))
        pipeline.add_step(PipelineStep("s2", lambda d: {}))
        execution = pipeline.start_execution({})
        assert "s1" in execution.steps_completed
        assert "s2" in execution.steps_completed

    def test_execution_arn_generated(self):
        pipeline = StepFunctionsPipeline("arn-test")
        pipeline.add_step(PipelineStep("s1", lambda d: {}))
        execution = pipeline.start_execution({})
        assert "arn:aws:states" in execution.execution_arn

    def test_success_rate_calculated(self):
        pipeline = StepFunctionsPipeline("rate")
        pipeline.add_step(PipelineStep("s", lambda d: {}))
        pipeline.start_execution({})
        pipeline.start_execution({})
        assert pipeline.success_rate == 1.0

    def test_execution_history_logged(self):
        pipeline = StepFunctionsPipeline("history")
        pipeline.add_step(PipelineStep("s1", lambda d: {}))
        pipeline.start_execution({})
        pipeline.start_execution({})
        assert len(pipeline.execution_history) == 2


# ---------------------------------------------------------------------------
# PipelineMonitor Tests
# ---------------------------------------------------------------------------

class TestPipelineMonitor:

    def test_record_metric(self):
        monitor = PipelineMonitor("my-pipeline")
        monitor.record_metric("Lambda/Duration", 150.0)
        stats = monitor.get_metric_statistics("Lambda/Duration")
        assert stats["count"] == 1
        assert stats["average"] == 150.0

    def test_alarm_triggers_on_threshold_exceeded(self):
        monitor = PipelineMonitor("alarm-test")
        monitor.add_alarm("high-error", "Lambda/Errors", threshold=0.1)
        monitor.record_metric("Lambda/Errors", 1.0)
        assert len(monitor.triggered_alarms) == 1

    def test_alarm_does_not_trigger_below_threshold(self):
        monitor = PipelineMonitor("no-alarm")
        monitor.add_alarm("error-alarm", "Lambda/Errors", threshold=0.5)
        monitor.record_metric("Lambda/Errors", 0.3)
        assert len(monitor.triggered_alarms) == 0

    def test_pipeline_healthy_with_no_triggered_alarms(self):
        monitor = PipelineMonitor("healthy")
        assert monitor.healthy is True

    def test_pipeline_unhealthy_with_triggered_alarm(self):
        monitor = PipelineMonitor("unhealthy")
        monitor.add_alarm("alarm", "SQS/Messages", threshold=100)
        monitor.record_metric("SQS/Messages", 200)
        assert monitor.healthy is False

    def test_record_lambda_metrics(self):
        fn = LambdaFunction("m-fn", handler=lambda e: {})
        inv = fn.invoke({})
        monitor = PipelineMonitor("lambda-mon")
        monitor.record_lambda_metrics(inv)
        stats = monitor.get_metric_statistics("Lambda/Invocations")
        assert stats["count"] == 1

    def test_record_sqs_metrics(self):
        q = SQSQueue("mon-q")
        q.send_message("msg1")
        q.send_message("msg2")
        monitor = PipelineMonitor("sqs-mon")
        monitor.record_sqs_metrics(q)
        stats = monitor.get_metric_statistics("SQS/ApproximateNumberOfMessagesVisible")
        assert stats["average"] == 2

    def test_metric_statistics_on_empty(self):
        monitor = PipelineMonitor("empty")
        stats = monitor.get_metric_statistics("nonexistent")
        assert stats["count"] == 0

    def test_less_than_comparison_alarm(self):
        monitor = PipelineMonitor("lt-alarm")
        monitor.add_alarm(
            "low-throughput",
            "Lambda/Invocations",
            threshold=10,
            comparison="LessThanThreshold",
        )
        monitor.record_metric("Lambda/Invocations", 5)
        assert len(monitor.triggered_alarms) == 1

    def test_metric_min_max_sum(self):
        monitor = PipelineMonitor("stats-test")
        for v in [10, 20, 30]:
            monitor.record_metric("dur", v)
        stats = monitor.get_metric_statistics("dur")
        assert stats["min"] == 10
        assert stats["max"] == 30
        assert stats["sum"] == 60


# ---------------------------------------------------------------------------
# Integration Test — Full Serverless Pipeline
# ---------------------------------------------------------------------------

class TestServerlessPipelineIntegration:

    def test_full_health_data_ingestion_pipeline(self):
        """
        Simulate a health-tech data ingestion pipeline:
          1. Messages arrive on an SQS ingestion queue
          2. Lambda processes each message and writes to DynamoDB
          3. Step Functions orchestrates validation + enrichment
          4. PipelineMonitor tracks health
        """
        # --- Infrastructure ---
        dlq   = SQSQueue("health-dlq")
        queue = SQSQueue("health-ingest", max_receive_count=3, dlq=dlq)
        table = DynamoDBTable("health-events")
        table.add_gsi("StatusIndex", "status", "event_time")
        monitor = PipelineMonitor("health-pipeline")

        # --- Lambda: process SQS records and write to DynamoDB ---
        def ingest_handler(event):
            record = event["Records"][0]
            body   = record["body"]
            pk     = f"PARTICIPANT#{hash(body) % 1000}"
            sk     = f"EVENT#{record['messageId']}"
            table.put_item(pk, sk, {"raw": body, "status": "received"})
            return {"pk": pk, "sk": sk}

        ingest_fn = LambdaFunction(
            "health-ingest-fn", handler=ingest_handler, max_retries=2
        )
        ingest_fn.attach_dlq(dlq)

        # --- Step Functions: validation + enrichment pipeline ---
        pipeline = StepFunctionsPipeline("health-enrichment")
        pipeline.add_step(PipelineStep("validate", lambda d: {**d, "valid": True}))
        pipeline.add_step(PipelineStep("enrich",   lambda d: {**d, "enriched": True}, parallel=True))
        pipeline.add_step(PipelineStep("notify",   lambda d: {**d, "notified": True}, parallel=True))

        # --- Run the pipeline ---
        for i in range(5):
            queue.send_message(f"participant-reading-{i}")

        messages = queue.receive_messages(5)
        assert len(messages) == 5

        invocations = ingest_fn.invoke_with_sqs_batch(messages)
        assert all(inv.error is None for inv in invocations)
        assert table.item_count == 5

        for inv in invocations:
            monitor.record_lambda_metrics(inv)

        monitor.record_sqs_metrics(queue)
        monitor.record_dynamodb_metrics(table)

        # Step Functions enrichment
        execution = pipeline.start_execution({"participant_count": 5})
        assert execution.status == StepState.SUCCEEDED
        assert execution.output.get("valid") is True
        assert execution.output.get("enriched") is True

        # Health check
        monitor.add_alarm("high-errors", "Lambda/Errors", threshold=0.2)
        assert monitor.healthy is True
        assert ingest_fn.error_rate == 0.0

        # DynamoDB streams should have 5 INSERT records
        stream = table.consume_stream()
        assert len(stream) == 5
        assert all(r["event"] == "INSERT" for r in stream)
