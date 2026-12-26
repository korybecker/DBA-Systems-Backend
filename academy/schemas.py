"""
backend/academy/schemas.py

Pydantic v2 request schemas for DBA Academy employee and administration
endpoints. Response payloads are assembled in AcademyService (dicts validated
through response_model=dict[str, Any] in the router) because lesson content
and practical-exercise configurations are polymorphic by lesson type.
"""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, field_validator

from academy.constants import (
    COMPLETION_REQUIREMENTS,
    DEADLINE_MODES,
    LESSON_TYPES,
    REQUIREMENT_TYPES,
)


class ProgramCreateRequest(BaseModel):
    title: str = Field(..., min_length=1, max_length=200, description="Program title")
    description: str = Field(default="", max_length=4000, description="Program description")
    display_order: int = Field(default=0, description="Ordering position")
    is_published: bool = Field(default=False, description="Published to assigned employees")
    is_ready_for_qualification: bool = Field(
        default=False,
        description="Program qualification curriculum is complete and suitable for onboarding",
    )


class ProgramUpdateRequest(BaseModel):
    title: Optional[str] = Field(None, min_length=1, max_length=200)
    description: Optional[str] = Field(None, max_length=4000)
    display_order: Optional[int] = None
    is_published: Optional[bool] = None
    is_archived: Optional[bool] = None
    is_ready_for_qualification: Optional[bool] = Field(
        default=None,
        description="Declare the program's qualification curriculum complete/ready (or withdraw readiness)",
    )


class UnitCreateRequest(BaseModel):
    program_id: str = Field(..., min_length=1)
    title: str = Field(..., min_length=1, max_length=200)
    description: str = Field(default="", max_length=4000)
    display_order: int = Field(default=0)
    completion_requirement: str = Field(default="all_lessons", max_length=100)
    is_published: bool = Field(default=False)


class UnitUpdateRequest(BaseModel):
    title: Optional[str] = Field(None, min_length=1, max_length=200)
    description: Optional[str] = Field(None, max_length=4000)
    display_order: Optional[int] = None
    completion_requirement: Optional[str] = Field(None, max_length=100)
    is_published: Optional[bool] = None
    is_archived: Optional[bool] = None


class QuizOptionInput(BaseModel):
    id: Optional[str] = Field(None, description="Existing option id when updating")
    label: str = Field(..., min_length=1, max_length=1000)
    is_correct: bool = Field(default=False)
    display_order: int = Field(default=0)


class QuizQuestionInput(BaseModel):
    id: Optional[str] = Field(None, description="Existing question id when updating")
    question_type: Literal["multiple_choice", "multiple_selection", "true_false"]
    prompt: str = Field(..., min_length=1, max_length=4000)
    explanation: str = Field(default="", max_length=4000)
    display_order: int = Field(default=0)
    points: int = Field(default=1, ge=1, le=100)
    options: list[QuizOptionInput] = Field(..., min_length=1)


class QuizUpdateRequest(BaseModel):
    passing_score: int = Field(default=80, ge=0, le=100)
    instructions: str = Field(default="", max_length=4000)
    questions: list[QuizQuestionInput] = Field(default_factory=list)

    @field_validator("questions")
    @classmethod
    def validate_question_options(cls, questions: list[QuizQuestionInput]) -> list[QuizQuestionInput]:
        for idx, q in enumerate(questions, start=1):
            if len(q.options) < 2:
                raise ValueError(f"Question {idx} requires at least two answer choices.")
            correct = [opt for opt in q.options if opt.is_correct]
            if not correct:
                raise ValueError(f"Question {idx} must mark at least one correct answer.")
            if q.question_type in ("multiple_choice", "true_false") and len(correct) != 1:
                raise ValueError(
                    f"Question {idx} ({q.question_type}) requires exactly one correct answer."
                )
        return questions


class LessonCreateRequest(BaseModel):
    unit_id: str = Field(..., min_length=1)
    title: str = Field(..., min_length=1, max_length=200)
    description: str = Field(default="", max_length=4000)
    display_order: int = Field(default=0)
    lesson_type: str = Field(default="text")
    content: Any = Field(default=None)
    completion_requirement: Optional[str] = Field(None)
    passing_score: Optional[int] = Field(None, ge=0, le=100)
    prerequisite_lesson_id: Optional[str] = Field(None)
    requirement_type: str = Field(
        default="qualification",
        description="qualification, continuing_education, or optional",
    )
    is_published: bool = Field(default=False)
    estimated_minutes: Optional[int] = Field(None, ge=1, le=10000)
    deadline_mode: str = Field(default="none", description="none, fixed, or relative")
    deadline_date: Optional[str] = Field(None, description="Fixed completion date/deadline")
    deadline_days: Optional[int] = Field(None, ge=1, le=3650, description="Days after assignment")
    assign_to_future_enrollees: bool = Field(
        default=False,
        description="Assign this continuing education lesson to future enrollees",
    )
    assign_to_current_enrollees: bool = Field(
        default=False,
        description="When published, assign to currently enrolled employees (CE obligations)",
    )

    @field_validator("lesson_type")
    @classmethod
    def validate_type(cls, value: str) -> str:
        if value not in LESSON_TYPES:
            raise ValueError(f"Invalid lesson type. Valid: {', '.join(LESSON_TYPES)}")
        return value

    @field_validator("completion_requirement")
    @classmethod
    def validate_requirement(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and value not in COMPLETION_REQUIREMENTS:
            raise ValueError(
                f"Invalid completion requirement. Valid: {', '.join(COMPLETION_REQUIREMENTS)}"
            )
        return value

    @field_validator("requirement_type")
    @classmethod
    def validate_requirement_type(cls, value: str) -> str:
        if value not in REQUIREMENT_TYPES:
            raise ValueError(
                f"Invalid requirement type. Valid: {', '.join(REQUIREMENT_TYPES)}"
            )
        return value

    @field_validator("deadline_mode")
    @classmethod
    def validate_deadline_mode(cls, value: str) -> str:
        if value not in DEADLINE_MODES:
            raise ValueError(f"Invalid deadline mode. Valid: {', '.join(DEADLINE_MODES)}")
        return value


class LessonUpdateRequest(BaseModel):
    unit_id: Optional[str] = Field(None)
    title: Optional[str] = Field(None, min_length=1, max_length=200)
    description: Optional[str] = Field(None, max_length=4000)
    display_order: Optional[int] = None
    lesson_type: Optional[str] = None
    content: Any = Field(default=None)
    completion_requirement: Optional[str] = None
    passing_score: Optional[int] = Field(None, ge=0, le=100)
    prerequisite_lesson_id: Optional[str] = None
    requirement_type: Optional[str] = None
    is_published: Optional[bool] = None
    is_archived: Optional[bool] = None
    estimated_minutes: Optional[int] = Field(None, ge=1, le=10000)
    deadline_mode: Optional[str] = None
    deadline_date: Optional[str] = None
    deadline_days: Optional[int] = Field(None, ge=1, le=3650)
    assign_to_future_enrollees: Optional[bool] = None
    assign_to_current_enrollees: Optional[bool] = None

    @field_validator("lesson_type")
    @classmethod
    def validate_type(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and value not in LESSON_TYPES:
            raise ValueError(f"Invalid lesson type. Valid: {', '.join(LESSON_TYPES)}")
        return value

    @field_validator("completion_requirement")
    @classmethod
    def validate_requirement(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and value not in COMPLETION_REQUIREMENTS:
            raise ValueError(
                f"Invalid completion requirement. Valid: {', '.join(COMPLETION_REQUIREMENTS)}"
            )
        return value

    @field_validator("requirement_type")
    @classmethod
    def validate_requirement_type(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and value not in REQUIREMENT_TYPES:
            raise ValueError(
                f"Invalid requirement type. Valid: {', '.join(REQUIREMENT_TYPES)}"
            )
        return value

    @field_validator("deadline_mode")
    @classmethod
    def validate_deadline_mode(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and value not in DEADLINE_MODES:
            raise ValueError(f"Invalid deadline mode. Valid: {', '.join(DEADLINE_MODES)}")
        return value


class ReorderRequest(BaseModel):
    ids: list[str] = Field(..., min_length=1)


class EnrollmentUpdateRequest(BaseModel):
    program_ids: list[str] = Field(default_factory=list)
    training_required: Optional[bool] = None


class RequireRetrainingRequest(BaseModel):
    """Explicit administrator requalification trigger (revokes production access)."""

    note: Optional[str] = Field(None, max_length=1000)
    confirm: bool = Field(
        default=False,
        description="Must be true when the action will revoke an employee's production access.",
    )


class LessonAssignmentCreateRequest(BaseModel):
    lesson_id: str = Field(..., min_length=1)
    deadline_mode: str = Field(default="none", description="none, fixed, or relative")
    deadline_date: Optional[str] = Field(None, description="Fixed completion date/deadline")
    deadline_days: Optional[int] = Field(None, ge=1, le=3650, description="Days after assignment")

    @field_validator("deadline_mode")
    @classmethod
    def validate_deadline_mode(cls, value: str) -> str:
        if value not in DEADLINE_MODES:
            raise ValueError(f"Invalid deadline mode. Valid: {', '.join(DEADLINE_MODES)}")
        return value


class LessonAssignmentUpdateRequest(BaseModel):
    deadline_mode: str = Field(..., description="none, fixed, or relative")
    deadline_date: Optional[str] = Field(None, description="Fixed completion date/deadline")
    deadline_days: Optional[int] = Field(None, ge=1, le=3650, description="Days after assignment")

    @field_validator("deadline_mode")
    @classmethod
    def validate_deadline_mode(cls, value: str) -> str:
        if value not in DEADLINE_MODES:
            raise ValueError(f"Invalid deadline mode. Valid: {', '.join(DEADLINE_MODES)}")
        return value


class AcknowledgeRequest(BaseModel):
    acknowledged: bool = Field(default=False)


class QuizAnswerInput(BaseModel):
    question_id: str = Field(..., min_length=1)
    selected_option_ids: list[str] = Field(default_factory=list)


class QuizSubmissionRequest(BaseModel):
    answers: list[QuizAnswerInput] = Field(default_factory=list)


class PracticalActionRequest(BaseModel):
    action_key: str = Field(..., min_length=1, max_length=100)
    payload: dict[str, Any] = Field(default_factory=dict)
