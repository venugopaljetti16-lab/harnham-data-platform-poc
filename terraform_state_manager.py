"""
Terraform State Manager
Demonstrates: IaC drift detection, resource lifecycle tracking,
plan validation, and state locking — Harnham Platform Engineer POC.
"""
from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class ResourceState(Enum):
    MANAGED = "managed"
    DRIFTED = "drifted"     # actual config differs from state
    ORPHANED = "orphaned"   # in state but not in plan
    PENDING = "pending"     # in plan but not yet applied
    DESTROYED = "destroyed"


class PlanAction(Enum):
    CREATE = "create"
    UPDATE = "update"
    DESTROY = "destroy"
    NO_CHANGE = "no_change"


class ApplyStatus(Enum):
    SUCCESS = "success"
    FAILED = "failed"
    PARTIAL = "partial"     # some resources applied, some failed


@dataclass
class TerraformResource:
    resource_id: str
    resource_type: str
    module: str
    state: ResourceState
    config: dict = field(default_factory=dict)
    actual_config: dict = field(default_factory=dict)  # what's actually deployed


@dataclass
class PlannedChange:
    resource_id: str
    resource_type: str
    action: PlanAction
    before: dict = field(default_factory=dict)
    after: dict = field(default_factory=dict)

    def is_destructive(self) -> bool:
        return self.action == PlanAction.DESTROY


@dataclass
class ApplyResult:
    workspace: str
    status: ApplyStatus
    changes_applied: list[str]
    changes_failed: list[str]
    duration_seconds: float

    def to_dict(self) -> dict:
        return {
            "workspace": self.workspace,
            "status": self.status.value,
            "applied_count": len(self.changes_applied),
            "failed_count": len(self.changes_failed),
            "duration_seconds": self.duration_seconds,
        }


@dataclass
class DriftReport:
    workspace: str
    total_resources: int
    drifted: list[str]
    orphaned: list[str]
    drift_detected: bool

    def to_dict(self) -> dict:
        return {
            "workspace": self.workspace,
            "total_resources": self.total_resources,
            "drifted_count": len(self.drifted),
            "orphaned_count": len(self.orphaned),
            "drift_detected": self.drift_detected,
            "drifted_resources": self.drifted,
            "orphaned_resources": self.orphaned,
        }


class TerraformStateManager:
    """
    Manages Terraform state operations:
    - Resource state tracking (managed, drifted, orphaned)
    - Drift detection between desired and actual config
    - Plan validation (destructive change warnings, required review)
    - Apply result recording
    - State locking (prevents concurrent applies)
    """

    def __init__(self):
        self._resources: dict[str, TerraformResource] = {}
        self._apply_history: list[ApplyResult] = []
        self._locked: bool = False
        self._lock_holder: str = ""

    def register(self, resource: TerraformResource) -> None:
        self._resources[resource.resource_id] = resource

    def lock(self, requester: str) -> bool:
        """Acquire state lock. Returns False if already locked."""
        if self._locked:
            return False
        self._locked = True
        self._lock_holder = requester
        return True

    def unlock(self, requester: str) -> bool:
        """Release state lock. Returns False if not held by requester."""
        if not self._locked or self._lock_holder != requester:
            return False
        self._locked = False
        self._lock_holder = ""
        return True

    def detect_drift(self, workspace: str) -> DriftReport:
        """Compare desired state against actual config to find drift."""
        drifted: list[str] = []
        orphaned: list[str] = []

        for rid, resource in self._resources.items():
            if resource.state == ResourceState.DRIFTED:
                drifted.append(rid)
            elif resource.state == ResourceState.ORPHANED:
                orphaned.append(rid)

        drift_detected = len(drifted) > 0 or len(orphaned) > 0
        return DriftReport(
            workspace=workspace,
            total_resources=len(self._resources),
            drifted=drifted,
            orphaned=orphaned,
            drift_detected=drift_detected,
        )

    def validate_plan(self, changes: list[PlannedChange]) -> dict:
        """
        Validate a Terraform plan.
        Returns: safe (bool), destructive_count, warnings, requires_approval.
        """
        destructive = [c for c in changes if c.is_destructive()]
        creates = [c for c in changes if c.action == PlanAction.CREATE]
        updates = [c for c in changes if c.action == PlanAction.UPDATE]
        warnings: list[str] = []

        if destructive:
            warnings.append(
                f"{len(destructive)} DESTROY action(s): {[c.resource_id for c in destructive]}."
            )

        requires_approval = len(destructive) > 0

        return {
            "safe": len(destructive) == 0,
            "create_count": len(creates),
            "update_count": len(updates),
            "destroy_count": len(destructive),
            "requires_approval": requires_approval,
            "warnings": warnings,
        }

    def record_apply(self, result: ApplyResult) -> None:
        self._apply_history.append(result)

    def apply_summary(self) -> dict:
        total = len(self._apply_history)
        if total == 0:
            return {"total_applies": 0, "success_rate_pct": 100.0}
        success = sum(1 for r in self._apply_history if r.status == ApplyStatus.SUCCESS)
        return {
            "total_applies": total,
            "success_rate_pct": round(success / total * 100, 1),
            "failed_applies": sum(1 for r in self._apply_history if r.status == ApplyStatus.FAILED),
        }
