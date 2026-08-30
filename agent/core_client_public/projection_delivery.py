"""Small typed delivery adapter for public Core tool projection events."""

from __future__ import annotations

from agent.core_projection_public import ProjectionEventKindV1


def deliver_tool_projection_event(
    event,
    *,
    tool_start_callback=None,
    tool_complete_callback=None,
    tool_failed_callback=None,
    tool_progress_callback=None,
) -> bool:
    """Deliver one tool event exactly once without failure/success drift."""
    if event.kind not in {
        ProjectionEventKindV1.TOOL_STARTED,
        ProjectionEventKindV1.TOOL_COMPLETED,
        ProjectionEventKindV1.TOOL_FAILED,
    }:
        return False

    data = event.public_data
    tool_call_id = str(data.get("tool_call_id") or event.event_id)
    tool_name = str(data.get("tool_name") or "")
    args = {}
    preview = str(data.get("preview") or "")

    if event.kind is ProjectionEventKindV1.TOOL_STARTED:
        if callable(tool_start_callback):
            tool_start_callback(tool_call_id, tool_name, args)
    elif event.kind is ProjectionEventKindV1.TOOL_COMPLETED:
        if callable(tool_complete_callback):
            tool_complete_callback(tool_call_id, tool_name, args, preview)
    else:
        error = preview
        if callable(tool_failed_callback):
            tool_failed_callback(tool_call_id, tool_name, args, error)
        elif callable(tool_progress_callback):
            tool_progress_callback(
                "tool.failed",
                tool_name,
                preview,
                args,
                tool_call_id=tool_call_id,
                error=error,
            )
    return True
