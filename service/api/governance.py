"""Governance endpoints: evaluations, feedback and release promotion."""

from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, Field, field_validator

from service.api.ops import require_admin
from service.governance import PLUGINS, Governance, build_governance

router = APIRouter(tags=["governance"])


def _governance(request: Request) -> Governance:
    return build_governance(request.app)


class EvalRequest(BaseModel):
    batch_id: str = Field(min_length=1)
    plugins: list[Literal["conclusion", "evidence"]] = Field(
        default_factory=lambda: list(PLUGINS)
    )
    references: list[dict[str, Any]] | None = None


class FeedbackItem(BaseModel):
    packet_id: str | None = Field(default=None, max_length=120)
    audit_unit_id: str = Field(min_length=1)
    teacher_proposal: str | dict[str, Any]
    teacher_source: str = Field(min_length=1, max_length=500)


class FeedbackRequest(BaseModel):
    batch_id: str = Field(min_length=1)
    feedback_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=80,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$",
    )
    items: list[FeedbackItem] = Field(min_length=1)

    @field_validator("feedback_id")
    @classmethod
    def _safe_component(cls, value: str | None) -> str | None:
        if value is not None and (".." in value or "\x00" in value):
            raise ValueError("feedback_id must be a safe path component")
        return value


class ActivateRequest(BaseModel):
    candidate_id: str = Field(min_length=1, max_length=120)


@router.post("/evals")
def create_evaluation(payload: EvalRequest, request: Request) -> dict[str, Any]:
    return _governance(request).evaluate_batch(
        payload.batch_id,
        plugins=list(payload.plugins),
        references=payload.references,
    )


@router.get("/evals/{eval_id}")
def get_evaluation(eval_id: str, request: Request) -> dict[str, Any]:
    return _governance(request).get_eval(eval_id)


@router.post("/feedback")
def create_feedback(payload: FeedbackRequest, request: Request) -> dict[str, Any]:
    return _governance(request).feedback(
        payload.batch_id,
        [item.model_dump() for item in payload.items],
        feedback_id=payload.feedback_id,
    )


@router.get("/releases")
def list_releases(request: Request) -> dict[str, Any]:
    return _governance(request).releases()


@router.post("/releases/activate")
def activate_release(
    payload: ActivateRequest,
    request: Request,
    _: None = Depends(require_admin),
) -> dict[str, Any]:
    return _governance(request).activate(payload.candidate_id)


@router.post("/releases/rollback")
def rollback_release(
    request: Request, _: None = Depends(require_admin)
) -> dict[str, Any]:
    return _governance(request).rollback()
