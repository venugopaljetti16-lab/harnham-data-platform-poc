# harnham-data-platform-poc

**Snowflake Data Platform POC — Platform Engineer (Harnham)**

Demonstrates cloud data platform engineering skills: Snowflake schema governance, Terraform IaC state management, data quality gates, and platform health monitoring.

---

## Modules

### 1. `snowflake_platform.py` — Snowflake Platform Manager
Production-grade data platform management for Snowflake on Azure:
- **Schema governance** — backward-compatibility enforcement: detects dropped columns (breaking), type changes (breaking), and new NOT NULL columns without defaults (breaking) vs new nullable columns (safe additions)
- **Data quality gates** — NOT NULL constraint checks, type violation detection, data freshness thresholds (warn at 25h, fail at 49h)
- **Pipeline run tracking** — status, rows processed, rejection rate per run
- **Platform health summary** — success rate, average rejection rate, registered table count

```python
mgr = SnowflakePlatformManager()
mgr.register_schema(TableSchema("orders", ...))
result = mgr.validate_schema_change("orders", proposed_schema)
# result.is_valid → False if breaking changes detected
# result.breaking_changes → ["Column 'id' type changed: INTEGER → VARCHAR."]
```

### 2. `terraform_state_manager.py` — Terraform State Manager
IaC state governance for Azure/Snowflake infrastructure deployments:
- **Drift detection** — identifies DRIFTED (config mismatch) and ORPHANED (state but not in plan) resources
- **State locking** — prevents concurrent Terraform applies; lock/unlock with requester tracking
- **Plan validation** — flags destructive DESTROY actions and requires explicit approval before apply
- **Apply result tracking** — records success/failure per workspace, computes historical success rate

```python
mgr = TerraformStateManager()
mgr.lock("ci-runner")
report = mgr.detect_drift("prod")  # → DriftReport(drift_detected=True, drifted=["rds-1"])
result = mgr.validate_plan(changes)  # → {"safe": False, "requires_approval": True}
```

---

## Tests

```bash
pytest test_platform.py -v
```

**24 tests — all passing:**

| Suite | Tests | Coverage |
|---|---|---|
| `TestSnowflakePlatformManager` | 13 | Schema breaking changes, data quality gates, pipeline health |
| `TestTerraformStateManager` | 11 | Lock/unlock, drift detection, plan validation, apply tracking |

---

## Tech Stack

- **Language:** Python 3.11 (stdlib only — no runtime dependencies)
- **Test framework:** pytest
- **Platform services demonstrated:** Snowflake (schema governance), Azure (IaC via Terraform)
- **Design patterns:** Schema registry, quality gate evaluation, IaC state machine

---

## Skills Demonstrated

| Skill | Evidence |
|---|---|
| Snowflake data platform | Schema registry, backward-compatibility enforcement, quality gate evaluation |
| Terraform IaC | State management, drift detection, destructive change approval gates |
| Data quality engineering | NULL constraints, type validation, freshness monitoring |
| Python engineering | Dataclasses, enums, property accessors, clean separation of concerns |
| Platform governance | State locking, plan validation, audit trail |
