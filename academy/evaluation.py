"""
backend/academy/evaluation.py

Pure evaluation helpers for DBA Academy quizzes and guided-exercise /
independent-assessment outcome validators. Kept free of SQL so the grading
and state-validation rules are deterministic and unit-testable.
"""

from __future__ import annotations

from typing import Any


def grade_quiz(
    questions: list[dict],
    answers: list[dict],
    passing_score: int,
) -> dict:
    """Grade quiz answers against question rows with options.

    Each question dict: {id, question_type, prompt, explanation, points,
    options: [{id, label, is_correct}]}.
    Each answer: {question_id, selected_option_ids: [option_id, ...]}.

    A question is correct only when the selected option set exactly equals
    the set of correct options (so multiple-selection questions must select
    every correct option and no incorrect ones). Invalid option ids are
    ignored (counted as not selected).
    """
    by_question: dict[str, list[str]] = {}
    for answer in answers or []:
        qid = str(answer.get("question_id", ""))
        selected = answer.get("selected_option_ids") or []
        if isinstance(selected, str):
            selected = [selected]
        cleaned = [str(opt) for opt in selected if opt is not None]
        by_question[qid] = cleaned

    total_points = 0
    earned_points = 0
    feedback: list[dict] = []

    for question in questions or []:
        points = int(question.get("points") or 1)
        total_points += points
        options = question.get("options") or []
        option_ids = {str(opt["id"]) for opt in options}
        correct_ids = {
            str(opt["id"]) for opt in options if bool(opt.get("is_correct"))
        }
        raw_selected = by_question.get(str(question["id"]), [])
        selected_ids = [opt for opt in raw_selected if opt in option_ids]
        selected_set = set(selected_ids)
        is_correct = bool(correct_ids) and selected_set == correct_ids
        if is_correct:
            earned_points += points
        feedback.append(
            {
                "question_id": str(question["id"]),
                "correct": is_correct,
                "selected_option_ids": selected_ids,
                "correct_option_ids": sorted(correct_ids),
                "explanation": question.get("explanation") or "",
            }
        )

    if total_points <= 0:
        score_percent = 0
        passed = False
    else:
        score_percent = int(round((earned_points / total_points) * 100))
        passed = score_percent >= int(passing_score)

    return {
        "score_percent": score_percent,
        "passed": passed,
        "earned_points": earned_points,
        "total_points": total_points,
        "passing_score": int(passing_score),
        "feedback": feedback,
    }


def evaluate_validation(spec: Any, context: dict) -> bool:
    """Evaluate a configured step/outcome validation against sandbox state.

    Supported validator types: action_performed, state_equals,
    agent_email_equals, agent_notes_contains, agent_followup_scheduled,
    agent_in_list. Composite forms: {"all_of": [...]}, {"any_of": [...]}.

    Context keys:
      action_log: list of {action_key, payload: dict} for the current
                  lesson/cycle (state-based + action-history validation)
      state: current training-session state dict (selected list/agent, ...)
      agents: {agent_key: agent row dict}
      lists: {list_key: list row dict}
      events: list of event row dicts
    """
    if not isinstance(spec, dict) or not spec:
        return False

    if "all_of" in spec:
        clauses = spec.get("all_of") or []
        return bool(clauses) and all(evaluate_validation(c, context) for c in clauses)
    if "any_of" in spec:
        clauses = spec.get("any_of") or []
        return bool(clauses) and any(evaluate_validation(c, context) for c in clauses)

    vtype = spec.get("type")
    params = spec.get("params") or {}
    if not isinstance(params, dict):
        return False

    if vtype == "action_performed":
        action_key = params.get("action_key")
        payload_match = params.get("payload_match") or {}
        for entry in context.get("action_log") or []:
            if entry.get("action_key") != action_key:
                continue
            payload = entry.get("payload") or {}
            if all(payload.get(k) == v for k, v in payload_match.items()):
                return True
        return False

    if vtype == "state_equals":
        expected = params.get("state") if isinstance(params.get("state"), dict) else {
            k: v for k, v in params.items() if k != "state"
        }
        state = context.get("state") or {}
        return bool(expected) and all(state.get(k) == v for k, v in expected.items())

    if vtype == "agent_email_equals":
        agent = _agent(context, params.get("agent_key"))
        if not agent:
            return False
        expected_email = str(params.get("email") or "").strip().lower()
        return bool(expected_email) and (
            str(agent.get("email") or "").strip().lower() == expected_email
        )

    if vtype == "agent_notes_contains":
        agent = _agent(context, params.get("agent_key"))
        if not agent:
            return False
        needle = str(params.get("text") or "").strip().lower()
        notes = str(agent.get("notes") or "").lower()
        return bool(needle) and needle in notes

    if vtype == "agent_followup_scheduled":
        agent = _agent(context, params.get("agent_key"))
        if not agent:
            return False
        agent_id = agent.get("id")
        needle = str(params.get("notes_contains") or "").strip().lower()
        for event in context.get("events") or []:
            if event.get("agent_id") != agent_id:
                continue
            if str(event.get("status") or "") == "Canceled":
                continue
            if needle and needle not in str(event.get("notes") or "").lower():
                continue
            if event.get("event_time"):
                return True
        return False

    if vtype == "agent_in_list":
        agent = _agent(context, params.get("agent_key"))
        target_list = (context.get("lists") or {}).get(params.get("list_key"))
        if not agent or not target_list:
            return False
        return agent.get("list_id") == target_list.get("id")

    # Unknown validator types never satisfy a step/outcome.
    return False


def _agent(context: dict, key: Any) -> dict | None:
    if not key:
        return None
    return (context.get("agents") or {}).get(str(key))


def validate_exercise_config(config: Any) -> list[str]:
    """Return a list of validation errors for a practical-exercise config."""
    errors: list[str] = []
    if not isinstance(config, dict):
        return ["Exercise configuration must be an object."]
    steps = config.get("steps")
    if not isinstance(steps, list) or not steps:
        errors.append("A guided exercise requires at least one step.")
        return errors
    seen_ids: set[str] = set()
    for idx, step in enumerate(steps, start=1):
        if not isinstance(step, dict):
            errors.append(f"Step {idx} must be an object.")
            continue
        if not str(step.get("instruction") or "").strip():
            errors.append(f"Step {idx} requires an instruction.")
        step_id = str(step.get("id") or "").strip()
        if step_id and step_id in seen_ids:
            errors.append(f"Step id '{step_id}' is duplicated.")
        if step_id:
            seen_ids.add(step_id)
        validation = step.get("validation")
        if not validation:
            errors.append(f"Step {idx} requires a validation/expected outcome.")
        else:
            errors.extend(_validate_validation_spec(validation, f"Step {idx}"))
    return errors


def validate_assessment_config(config: Any) -> list[str]:
    """Return a list of validation errors for an independent assessment."""
    errors: list[str] = []
    if not isinstance(config, dict):
        return ["Assessment configuration must be an object."]
    if not str(config.get("scenario") or "").strip():
        errors.append("An independent assessment requires a scenario.")
    outcomes = config.get("required_outcomes")
    if not isinstance(outcomes, list) or not outcomes:
        errors.append("An independent assessment requires at least one required outcome.")
        return errors
    seen_ids: set[str] = set()
    for idx, outcome in enumerate(outcomes, start=1):
        if not isinstance(outcome, dict):
            errors.append(f"Outcome {idx} must be an object.")
            continue
        outcome_id = str(outcome.get("id") or "").strip()
        if outcome_id and outcome_id in seen_ids:
            errors.append(f"Outcome id '{outcome_id}' is duplicated.")
        if outcome_id:
            seen_ids.add(outcome_id)
        if not str(outcome.get("description") or "").strip():
            errors.append(f"Outcome {idx} requires a description.")
        if not outcome.get("validation"):
            errors.append(f"Outcome {idx} requires a validation rule.")
        else:
            errors.extend(_validate_validation_spec(outcome["validation"], f"Outcome {idx}"))
    return errors


_KNOWN_VALIDATORS = {
    "action_performed",
    "state_equals",
    "agent_email_equals",
    "agent_notes_contains",
    "agent_followup_scheduled",
    "agent_in_list",
}


def _validate_validation_spec(spec: Any, prefix: str) -> list[str]:
    errors: list[str] = []
    if not isinstance(spec, dict):
        return [f"{prefix}: validation must be an object."]
    if "all_of" in spec or "any_of" in spec:
        key = "all_of" if "all_of" in spec else "any_of"
        clauses = spec.get(key)
        if not isinstance(clauses, list) or not clauses:
            return [f"{prefix}: '{key}' must contain at least one validation."]
        for idx, clause in enumerate(clauses, start=1):
            errors.extend(_validate_validation_spec(clause, f"{prefix}.{key}[{idx}]"))
        return errors
    vtype = spec.get("type")
    if vtype not in _KNOWN_VALIDATORS:
        return [f"{prefix}: unsupported validation type '{vtype}'."]
    return errors
