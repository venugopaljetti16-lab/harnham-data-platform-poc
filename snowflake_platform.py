"""
Snowflake Data Platform Manager
Demonstrates: schema governance, data pipeline management, quality gate enforcement,
and platform health monitoring — Harnham Platform Engineer POC.
"""
from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class PipelineStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


class DataQualityLevel(Enum):
    PASS = "pass"
    WARN = "warn"
    FAIL = "fail"


class SchemaChangeType(Enum):
    ADD_COLUMN = "add_column"
    DROP_COLUMN = "drop_column"
    MODIFY_TYPE = "modify_type"
    RENAME_TABLE = "rename_table"
    ADD_TABLE = "add_table"
    DROP_TABLE = "drop_table"


@dataclass
class ColumnSpec:
    name: str
    data_type: str
    nullable: bool = True
    default_value: Optional[str] = None


@dataclass
class TableSchema:
    table_name: str
    database: str
    schema_name: str
    columns: list[ColumnSpec] = field(default_factory=list)
    owner: str = ""
    tags: dict = field(default_factory=dict)

    def column_names(self) -> set[str]:
        return {c.name for c in self.columns}

    def column_types(self) -> dict[str, str]:
        return {c.name: c.data_type for c in self.columns}


@dataclass
class SchemaValidationResult:
    table_name: str
    is_valid: bool
    breaking_changes: list[str]
    warnings: list[str]
    additions: list[str]

    def to_dict(self) -> dict:
        return {
            "table_name": self.table_name,
            "is_valid": self.is_valid,
            "breaking_changes": self.breaking_changes,
            "warnings": self.warnings,
            "additions": self.additions,
        }


@dataclass
class PipelineRun:
    run_id: str
    pipeline_name: str
    status: PipelineStatus
    rows_processed: int = 0
    rows_rejected: int = 0
    duration_seconds: float = 0.0
    error_message: str = ""

    @property
    def rejection_rate(self) -> float:
        total = self.rows_processed + self.rows_rejected
        if total == 0:
            return 0.0
        return self.rows_rejected / total

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "pipeline_name": self.pipeline_name,
            "status": self.status.value,
            "rows_processed": self.rows_processed,
            "rows_rejected": self.rows_rejected,
            "rejection_rate": round(self.rejection_rate, 4),
            "duration_seconds": self.duration_seconds,
        }


@dataclass
class DataQualityReport:
    table_name: str
    level: DataQualityLevel
    row_count: int
    null_violations: dict          # column → null count
    type_violations: dict          # column → violation count
    freshness_hours: float         # hours since last load
    findings: list[str]

    def to_dict(self) -> dict:
        return {
            "table_name": self.table_name,
            "level": self.level.value,
            "row_count": self.row_count,
            "null_violations": self.null_violations,
            "type_violations": self.type_violations,
            "freshness_hours": self.freshness_hours,
            "findings": self.findings,
        }


class SnowflakePlatformManager:
    """
    Manages Snowflake data platform operations:
    - Schema registry and backward-compatibility enforcement
    - Pipeline run tracking with rejection rate monitoring
    - Data quality gate evaluation (nulls, types, freshness)
    - Platform health summary
    """

    MAX_REJECTION_RATE = 0.05       # 5% rejection triggers failure
    MAX_FRESHNESS_HOURS = 25.0      # data older than 25h triggers warning
    CRITICAL_FRESHNESS_HOURS = 49.0

    def __init__(self):
        self._schemas: dict[str, TableSchema] = {}     # table_name → schema
        self._pipeline_runs: list[PipelineRun] = []

    def register_schema(self, schema: TableSchema) -> None:
        self._schemas[schema.table_name] = schema

    def validate_schema_change(
        self,
        table_name: str,
        proposed_schema: TableSchema,
    ) -> SchemaValidationResult:
        """Detect breaking vs non-breaking schema changes."""
        breaking: list[str] = []
        warnings: list[str] = []
        additions: list[str] = []

        existing = self._schemas.get(table_name)
        if existing is None:
            # New table — no breaking changes
            additions.append(f"New table '{table_name}' registered.")
            return SchemaValidationResult(
                table_name=table_name,
                is_valid=True,
                breaking_changes=[],
                warnings=[],
                additions=additions,
            )

        existing_cols = existing.column_types()
        proposed_cols = proposed_schema.column_types()

        # Dropped columns — breaking
        dropped = set(existing_cols.keys()) - set(proposed_cols.keys())
        for col in sorted(dropped):
            breaking.append(f"Column '{col}' dropped — breaking change for downstream consumers.")

        # Type changes — potentially breaking
        for col in set(existing_cols.keys()) & set(proposed_cols.keys()):
            if existing_cols[col] != proposed_cols[col]:
                breaking.append(
                    f"Column '{col}' type changed: {existing_cols[col]} → {proposed_cols[col]}."
                )

        # New nullable columns — warnings
        for col in sorted(set(proposed_cols.keys()) - set(existing_cols.keys())):
            col_spec = next(c for c in proposed_schema.columns if c.name == col)
            if col_spec.nullable:
                additions.append(f"New nullable column '{col}' ({proposed_cols[col]}) added.")
            else:
                breaking.append(f"New NOT NULL column '{col}' added without default — breaking for existing rows.")

        is_valid = len(breaking) == 0
        return SchemaValidationResult(
            table_name=table_name,
            is_valid=is_valid,
            breaking_changes=breaking,
            warnings=warnings,
            additions=additions,
        )

    def record_pipeline_run(self, run: PipelineRun) -> None:
        self._pipeline_runs.append(run)

    def evaluate_data_quality(
        self,
        table_name: str,
        row_count: int,
        null_violations: dict,
        type_violations: dict,
        freshness_hours: float,
    ) -> DataQualityReport:
        """Evaluate data quality and return a gate result."""
        findings: list[str] = []
        level = DataQualityLevel.PASS

        schema = self._schemas.get(table_name)
        not_null_cols = set()
        if schema:
            not_null_cols = {c.name for c in schema.columns if not c.nullable}

        # Null violations on NOT NULL columns
        for col, count in null_violations.items():
            if count > 0:
                if col in not_null_cols:
                    findings.append(f"NOT NULL constraint violated: {count} null(s) in '{col}'.")
                    level = DataQualityLevel.FAIL
                else:
                    findings.append(f"Warning: {count} null(s) in nullable column '{col}'.")
                    if level == DataQualityLevel.PASS:
                        level = DataQualityLevel.WARN

        # Type violations
        for col, count in type_violations.items():
            if count > 0:
                findings.append(f"Type violation: {count} invalid value(s) in column '{col}'.")
                level = DataQualityLevel.FAIL

        # Freshness
        if freshness_hours >= self.CRITICAL_FRESHNESS_HOURS:
            findings.append(f"Data critically stale: {freshness_hours:.1f}h since last load (limit: {self.CRITICAL_FRESHNESS_HOURS}h).")
            level = DataQualityLevel.FAIL
        elif freshness_hours >= self.MAX_FRESHNESS_HOURS:
            findings.append(f"Data freshness warning: {freshness_hours:.1f}h since last load (warning: {self.MAX_FRESHNESS_HOURS}h).")
            if level == DataQualityLevel.PASS:
                level = DataQualityLevel.WARN

        # Row count sanity
        if row_count == 0:
            findings.append("Table has zero rows — pipeline may not have loaded data.")
            level = DataQualityLevel.FAIL

        if not findings:
            findings.append("All data quality checks passed.")

        return DataQualityReport(
            table_name=table_name,
            level=level,
            row_count=row_count,
            null_violations=null_violations,
            type_violations=type_violations,
            freshness_hours=freshness_hours,
            findings=findings,
        )

    def platform_health(self) -> dict:
        """Return overall platform health summary."""
        total_runs = len(self._pipeline_runs)
        if total_runs == 0:
            return {"total_runs": 0, "success_rate_pct": 100.0, "avg_rejection_rate": 0.0}
        success = sum(1 for r in self._pipeline_runs if r.status == PipelineStatus.SUCCESS)
        avg_rejection = sum(r.rejection_rate for r in self._pipeline_runs) / total_runs
        return {
            "total_runs": total_runs,
            "success_rate_pct": round(success / total_runs * 100, 1),
            "failed_runs": sum(1 for r in self._pipeline_runs if r.status == PipelineStatus.FAILED),
            "avg_rejection_rate": round(avg_rejection, 4),
            "registered_tables": len(self._schemas),
        }
