"""
Tests for Harnham Platform Engineer POC.
Covers: SnowflakePlatformManager, TerraformStateManager.
"""
import pytest
from snowflake_platform import (
    SnowflakePlatformManager, TableSchema, ColumnSpec,
    PipelineRun, PipelineStatus, DataQualityLevel,
)
from terraform_state_manager import (
    TerraformStateManager, TerraformResource, ResourceState,
    PlannedChange, PlanAction, ApplyResult, ApplyStatus,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _table(name, cols=None) -> TableSchema:
    if cols is None:
        cols = [
            ColumnSpec("id", "INTEGER", nullable=False),
            ColumnSpec("name", "VARCHAR", nullable=True),
            ColumnSpec("value", "FLOAT", nullable=True),
        ]
    return TableSchema(table_name=name, database="PROD", schema_name="PUBLIC", columns=cols)


def _pipeline_run(run_id, status=PipelineStatus.SUCCESS, rows=1000, rejected=0) -> PipelineRun:
    return PipelineRun(
        run_id=run_id,
        pipeline_name="etl_pipeline",
        status=status,
        rows_processed=rows,
        rows_rejected=rejected,
        duration_seconds=30.0,
    )


def _tf_resource(rid, state=ResourceState.MANAGED) -> TerraformResource:
    return TerraformResource(
        resource_id=rid,
        resource_type="azurerm_snowflake_table",
        module="data_platform",
        state=state,
    )


# ---------------------------------------------------------------------------
# SnowflakePlatformManager Tests
# ---------------------------------------------------------------------------

class TestSnowflakePlatformManager:
    def test_new_table_schema_is_valid(self):
        mgr = SnowflakePlatformManager()
        result = mgr.validate_schema_change("orders", _table("orders"))
        assert result.is_valid is True
        assert len(result.breaking_changes) == 0

    def test_drop_column_is_breaking(self):
        mgr = SnowflakePlatformManager()
        mgr.register_schema(_table("orders"))
        new_schema = TableSchema(
            table_name="orders", database="PROD", schema_name="PUBLIC",
            columns=[ColumnSpec("id", "INTEGER", nullable=False)],  # dropped name and value
        )
        result = mgr.validate_schema_change("orders", new_schema)
        assert result.is_valid is False
        assert any("dropped" in b.lower() for b in result.breaking_changes)

    def test_type_change_is_breaking(self):
        mgr = SnowflakePlatformManager()
        mgr.register_schema(_table("orders"))
        new_schema = TableSchema(
            table_name="orders", database="PROD", schema_name="PUBLIC",
            columns=[
                ColumnSpec("id", "VARCHAR", nullable=False),  # changed from INTEGER
                ColumnSpec("name", "VARCHAR", nullable=True),
                ColumnSpec("value", "FLOAT", nullable=True),
            ],
        )
        result = mgr.validate_schema_change("orders", new_schema)
        assert result.is_valid is False
        assert any("type changed" in b.lower() for b in result.breaking_changes)

    def test_add_nullable_column_is_not_breaking(self):
        mgr = SnowflakePlatformManager()
        mgr.register_schema(_table("orders"))
        new_cols = [
            ColumnSpec("id", "INTEGER", nullable=False),
            ColumnSpec("name", "VARCHAR", nullable=True),
            ColumnSpec("value", "FLOAT", nullable=True),
            ColumnSpec("description", "VARCHAR", nullable=True),  # new nullable column
        ]
        new_schema = TableSchema(table_name="orders", database="PROD", schema_name="PUBLIC", columns=new_cols)
        result = mgr.validate_schema_change("orders", new_schema)
        assert result.is_valid is True
        assert len(result.additions) > 0

    def test_add_not_null_column_is_breaking(self):
        mgr = SnowflakePlatformManager()
        mgr.register_schema(_table("orders"))
        new_cols = [
            ColumnSpec("id", "INTEGER", nullable=False),
            ColumnSpec("name", "VARCHAR", nullable=True),
            ColumnSpec("value", "FLOAT", nullable=True),
            ColumnSpec("required_field", "INTEGER", nullable=False),  # NOT NULL without default
        ]
        new_schema = TableSchema(table_name="orders", database="PROD", schema_name="PUBLIC", columns=new_cols)
        result = mgr.validate_schema_change("orders", new_schema)
        assert result.is_valid is False

    def test_data_quality_pass_on_clean_data(self):
        mgr = SnowflakePlatformManager()
        mgr.register_schema(_table("orders"))
        report = mgr.evaluate_data_quality(
            "orders", row_count=5000,
            null_violations={}, type_violations={},
            freshness_hours=2.0,
        )
        assert report.level == DataQualityLevel.PASS

    def test_data_quality_fail_on_not_null_violation(self):
        mgr = SnowflakePlatformManager()
        mgr.register_schema(_table("orders"))
        report = mgr.evaluate_data_quality(
            "orders", row_count=5000,
            null_violations={"id": 10},  # NOT NULL column
            type_violations={}, freshness_hours=2.0,
        )
        assert report.level == DataQualityLevel.FAIL

    def test_data_quality_warn_on_stale_data(self):
        mgr = SnowflakePlatformManager()
        mgr.register_schema(_table("orders"))
        report = mgr.evaluate_data_quality(
            "orders", row_count=5000,
            null_violations={}, type_violations={},
            freshness_hours=26.0,  # over 25h threshold
        )
        assert report.level == DataQualityLevel.WARN

    def test_data_quality_fail_on_zero_rows(self):
        mgr = SnowflakePlatformManager()
        report = mgr.evaluate_data_quality(
            "orders", row_count=0,
            null_violations={}, type_violations={}, freshness_hours=1.0,
        )
        assert report.level == DataQualityLevel.FAIL

    def test_data_quality_fail_on_critical_staleness(self):
        mgr = SnowflakePlatformManager()
        report = mgr.evaluate_data_quality(
            "orders", row_count=1000,
            null_violations={}, type_violations={}, freshness_hours=50.0,
        )
        assert report.level == DataQualityLevel.FAIL

    def test_pipeline_run_recorded_in_health(self):
        mgr = SnowflakePlatformManager()
        mgr.record_pipeline_run(_pipeline_run("r1"))
        mgr.record_pipeline_run(_pipeline_run("r2", status=PipelineStatus.FAILED))
        health = mgr.platform_health()
        assert health["total_runs"] == 2
        assert health["failed_runs"] == 1

    def test_rejection_rate_computed(self):
        mgr = SnowflakePlatformManager()
        mgr.record_pipeline_run(_pipeline_run("r1", rows=1000, rejected=50))
        health = mgr.platform_health()
        assert health["avg_rejection_rate"] == pytest.approx(0.0476, abs=0.001)

    def test_to_dict_structure(self):
        mgr = SnowflakePlatformManager()
        mgr.register_schema(_table("orders"))
        report = mgr.evaluate_data_quality("orders", 100, {}, {}, 1.0)
        d = report.to_dict()
        assert "table_name" in d and "level" in d and "findings" in d


# ---------------------------------------------------------------------------
# TerraformStateManager Tests
# ---------------------------------------------------------------------------

class TestTerraformStateManager:
    def test_lock_acquired_successfully(self):
        mgr = TerraformStateManager()
        assert mgr.lock("ci-runner-1") is True

    def test_second_lock_fails_when_held(self):
        mgr = TerraformStateManager()
        mgr.lock("ci-runner-1")
        assert mgr.lock("ci-runner-2") is False

    def test_unlock_by_correct_holder(self):
        mgr = TerraformStateManager()
        mgr.lock("ci-runner-1")
        assert mgr.unlock("ci-runner-1") is True

    def test_unlock_by_wrong_holder_fails(self):
        mgr = TerraformStateManager()
        mgr.lock("ci-runner-1")
        assert mgr.unlock("ci-runner-2") is False

    def test_drift_detected_for_drifted_resource(self):
        mgr = TerraformStateManager()
        mgr.register(_tf_resource("r1", ResourceState.DRIFTED))
        mgr.register(_tf_resource("r2", ResourceState.MANAGED))
        report = mgr.detect_drift("prod")
        assert report.drift_detected is True
        assert "r1" in report.drifted

    def test_no_drift_when_all_managed(self):
        mgr = TerraformStateManager()
        mgr.register(_tf_resource("r1"))
        mgr.register(_tf_resource("r2"))
        report = mgr.detect_drift("prod")
        assert report.drift_detected is False

    def test_orphaned_resource_detected(self):
        mgr = TerraformStateManager()
        mgr.register(_tf_resource("r1", ResourceState.ORPHANED))
        report = mgr.detect_drift("prod")
        assert report.drift_detected is True
        assert "r1" in report.orphaned

    def test_plan_with_destroy_requires_approval(self):
        mgr = TerraformStateManager()
        changes = [
            PlannedChange("r1", "azurerm_resource_group", PlanAction.DESTROY),
            PlannedChange("r2", "azurerm_storage", PlanAction.CREATE),
        ]
        result = mgr.validate_plan(changes)
        assert result["requires_approval"] is True
        assert result["destroy_count"] == 1
        assert result["safe"] is False

    def test_plan_with_no_destroy_is_safe(self):
        mgr = TerraformStateManager()
        changes = [
            PlannedChange("r1", "azurerm_storage", PlanAction.CREATE),
            PlannedChange("r2", "azurerm_app", PlanAction.UPDATE),
        ]
        result = mgr.validate_plan(changes)
        assert result["safe"] is True
        assert result["requires_approval"] is False

    def test_apply_summary_success_rate(self):
        mgr = TerraformStateManager()
        mgr.record_apply(ApplyResult("prod", ApplyStatus.SUCCESS, ["r1"], [], 45.0))
        mgr.record_apply(ApplyResult("prod", ApplyStatus.FAILED, [], ["r2"], 5.0))
        summary = mgr.apply_summary()
        assert summary["success_rate_pct"] == 50.0

    def test_to_dict_structure(self):
        mgr = TerraformStateManager()
        mgr.register(_tf_resource("r1", ResourceState.DRIFTED))
        report = mgr.detect_drift("prod")
        d = report.to_dict()
        assert "drift_detected" in d and "drifted_count" in d
