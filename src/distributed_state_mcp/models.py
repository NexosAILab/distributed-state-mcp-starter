"""Pydantic schemas and models for distributed agent state management."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field


class SessionStatus(str, Enum):
    IDLE = "idle"
    RUNNING = "running"
    CHECKPOINTED = "checkpointed"
    FAILED = "failed"
    RECOVERED = "recovered"
    COMPLETED = "completed"


class StepExecution(BaseModel):
    step_id: int
    step_name: str
    status: str = "completed"  # pending, running, completed, failed
    input_payload: Dict[str, Any] = Field(default_factory=dict)
    output_payload: Optional[Dict[str, Any]] = None
    started_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    completed_at: Optional[str] = None
    error_message: Optional[str] = None


class AgentCheckpoint(BaseModel):
    session_id: str
    checkpoint_id: str
    step_index: int
    state_payload: Dict[str, Any] = Field(default_factory=dict)
    status: SessionStatus = SessionStatus.CHECKPOINTED
    created_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    worker_id: Optional[str] = None


class SessionState(BaseModel):
    session_id: str
    status: SessionStatus = SessionStatus.IDLE
    current_step: int = 0
    total_steps: int = 0
    state_tree: Dict[str, Any] = Field(default_factory=dict)
    steps_history: List[StepExecution] = Field(default_factory=list)
    worker_lock_id: Optional[str] = None
    lock_expires_at: Optional[float] = None
    created_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    updated_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
