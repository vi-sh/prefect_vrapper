"""Alert utilities for sending notifications about function/flow runs.

This module provides the core functionality for building and sending
adaptive cards to webhooks (Teams, Slack, etc.) when functions fail or
run longer than expected. Works with any Python function or Prefect flows.
"""

import requests
import logging
from enum import Enum
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional, Any, Dict, List, Tuple

from .config import get_default_config, NotifyConfig

logger = logging.getLogger(__name__)

try:
    from prefect.context import get_run_context
except ImportError:
    get_run_context = None
    logger.warning("Prefect not installed. Flow context features will be disabled.")


class AlertType(Enum):
    """Types of alerts that can be sent."""
    FAILED = "failed"
    LONG_RUNNING = "long_running"
    WARNING = "warning"
    SUCCESS = "success"


@dataclass
class FlowRunMetadata:
    """Metadata about a function/flow run."""
    flow_name: str
    flow_run_name: str
    flow_run_id: Optional[str] = None
    state: Optional[str] = None
    duration_seconds: Optional[float] = None
    start_time: Optional[datetime] = None
    exception: Optional[Any] = None
    extra_facts: Dict[str, Any] = field(default_factory=dict)


@dataclass
class AlertMetadata:
    """Metadata for alert styling and content."""
    alert_type: AlertType
    title: str
    status_value: str
    status_color: str
    message: str


def get_flow_run_duration(flow_run: Any) -> Optional[float]:
    """Calculate the duration of a function/flow run (in seconds).

    Attempts to use start_time and end_time if both are available; otherwise
    falls back to (now - start_time). Returns None if no start_time present.
    """
    if not flow_run:
        return None

    try:
        start_time = getattr(flow_run, "start_time", None)
        if not start_time:
            return None

        end_time = getattr(flow_run, "end_time", None)

        # Ensure we use timezone-aware 'now' if start_time is timezone-aware
        if start_time.tzinfo:
            now = datetime.now(timezone.utc)
        else:
            now = datetime.now()

        finish = end_time or now
        duration_seconds = (finish - start_time).total_seconds()
        return duration_seconds
    except Exception as e:
        logger.warning(f"Failed to compute duration for flow run: {e}")
        return None


def gather_flow_run_metadata_from_context() -> Tuple[Optional[str], Optional[float], Optional[str], Optional[datetime]]:
    """Gather flow run metadata from Prefect context if available.

    Returns:
        Tuple of (flow_run_id, duration_seconds, state_name, start_time) or (None, None, None, None) if context unavailable.
    """
    if not get_run_context:
        return None, None, None, None

    try:
        ctx = get_run_context()

        # Get flow_run_id
        flow_run_id = getattr(ctx.flow_run, "id", None)

        # Calculate duration
        duration = get_flow_run_duration(ctx.flow_run)
        logger.debug(f"Flow run duration from context: {duration}")

        # Get state
        flow_run_state = getattr(ctx.flow_run, "state", None)
        state_name = None
        if flow_run_state and hasattr(flow_run_state, "name"):
            state_name = flow_run_state.name

        # Get start time
        start_time = getattr(ctx.flow_run, "start_time", None)

        logger.debug(f"Flow run state from context: {state_name}, duration: {duration}")

        return flow_run_id, duration, state_name, start_time
    except Exception as e:
        logger.error(f"Failed to get flow run context: {e}", exc_info=True)
        return None, None, None, None


def format_flow_run_duration(duration_seconds: Optional[float]) -> str:
    """Format flow run duration in seconds.

    Args:
        duration_seconds: Flow run duration in seconds (can be None).

    Returns:
        duration string (e.g., "5 minutes and 30 seconds").
        Returns "N/A" if duration is None.

    Examples:
        >>> format_flow_run_duration(90)
        "1 minutes and 30 seconds"
        >>> format_flow_run_duration(3665)
        "1 hour, 1 minutes and 5 seconds"
        >>> format_flow_run_duration(None)
        "N/A"
    """
    if duration_seconds is None:
        return "N/A"

    try:
        total_seconds = round(duration_seconds)
        hours = total_seconds // 3600
        minutes = (total_seconds % 3600) // 60
        seconds = total_seconds % 60

        if hours > 0:
            return f"{hours} hours, {minutes} minutes and {seconds} seconds"
        elif minutes > 0:
            return f"{minutes} minutes and {seconds} seconds"
        else:
            return f"{seconds} seconds"
    except Exception as e:
        logger.warning(f"Failed to format flow run duration: {e}, raw value: {duration_seconds}")
        return str(duration_seconds)


def format_datetime(dt: Optional[datetime]) -> str:
    """Format a datetime object to a readable string.
    
    Args:
        dt: Datetime object to format
        
    Returns:
        Formatted datetime string or "N/A" if dt is None
    """
    if dt is None:
        return "N/A"
    
    try:
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except Exception as e:
        logger.warning(f"Failed to format datetime: {e}")
        return str(dt)


def truncate_message(message: str, max_chars: int) -> str:
    """Truncate a message to a maximum character length."""
    if len(message) <= max_chars:
        return message
    return message[:max_chars - 3] + "..."


def determine_alert_metadata(
    flow_run_info: FlowRunMetadata,
    config: NotifyConfig,
    notify_on_success: bool = False
) -> Optional[AlertMetadata]:
    """Determine the alert type and metadata based on flow run info.
    
    Args:
        flow_run_info: Flow run metadata
        config: Notification configuration
        notify_on_success: Whether to send alerts for successful runs
        
    Returns:
        AlertMetadata if an alert should be sent, None otherwise
    """
    duration_seconds = flow_run_info.duration_seconds or 0
    duration_str = format_flow_run_duration(flow_run_info.duration_seconds)

    # Check if failed
    is_failed = flow_run_info.state == 'Failed' or bool(flow_run_info.exception)

    if is_failed:
        message_raw = (
            str(flow_run_info.exception).strip()
            if flow_run_info.exception
            else "Flow failed with no error captured"
        )

        return AlertMetadata(
            alert_type=AlertType.FAILED,
            title="🚨 Failure Notification",
            status_value="❌ Failed",
            status_color="Attention",
            message=truncate_message(message_raw, config.max_message_chars)
        )

    # Check if long-running
    is_long_running = duration_seconds > config.timeout_threshold

    if is_long_running:
        return AlertMetadata(
            alert_type=AlertType.LONG_RUNNING,
            title="⚠️ Long Running Notification",
            status_value="⚠️ Succeeded (Long Running)",
            status_color="Warning",
            message=f"Run succeeded but took more than {config.timeout_threshold // 60} minutes (Duration: {duration_str})"
        )

    # Success notification (optional)
    if notify_on_success:
        return AlertMetadata(
            alert_type=AlertType.SUCCESS,
            title="✅ Success Notification",
            status_value="✅ Succeeded",
            status_color="Good",
            message=f"Flow completed successfully in {duration_str}"
        )

    # No alert needed
    return None


def build_fact_list(flow_run_info: FlowRunMetadata, alert_metadata: AlertMetadata, config: NotifyConfig, is_prefect_context: bool = False) -> List[Dict[str, str]]:
    """Build the list of facts for the adaptive card.
    
    Args:
        flow_run_info: Flow run metadata
        alert_metadata: Alert metadata
        config: Notification configuration
        is_prefect_context: Whether running in a Prefect flow context
    """
    time_of_alert = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    flow_run_url = (
        f"{config.flow_run_base_url}{flow_run_info.flow_run_id}"
        if flow_run_info.flow_run_id and config.flow_run_base_url
        else "N/A"
    )
    duration_str = format_flow_run_duration(flow_run_info.duration_seconds)
    start_time_str = format_datetime(flow_run_info.start_time)

    # Use different labels based on context
    if is_prefect_context:
        facts = [
            {"title": "Flow name:", "value": flow_run_info.flow_name},
            {"title": "Flow run name:", "value": flow_run_info.flow_run_name},
            {"title": "Started at:", "value": start_time_str},
            {"title": "Alert time:", "value": time_of_alert},
            {"title": "Duration:", "value": duration_str},
            {"title": "Status:", "value": alert_metadata.status_value},
        ]
    else:
        # For regular functions, skip the execution ID (always "unknown")
        facts = [
            {"title": "Function:", "value": flow_run_info.flow_name},
            {"title": "Started at:", "value": start_time_str},
            {"title": "Alert time:", "value": time_of_alert},
            {"title": "Duration:", "value": duration_str},
            {"title": "Status:", "value": alert_metadata.status_value},
        ]
    
    # Add flow run URL if available (only for Prefect context)
    if is_prefect_context and flow_run_url != "N/A":
        facts.append({"title": "Run URL:", "value": f"[View Details]({flow_run_url})"})
    
    facts.append({"title": "Message:", "value": alert_metadata.message})

    # Add retry metadata if available
    retry_metadata = flow_run_info.extra_facts.get('retry_metadata')
    if retry_metadata:
        retry_summary = _format_retry_summary(retry_metadata)
        if retry_summary:
            facts.append({"title": "Retry Summary:", "value": retry_summary})
    
    # Add decorator stats if available
    decorator_stats = flow_run_info.extra_facts.get('decorator_stats')
    if decorator_stats:
        stats_summary = _format_decorator_stats(decorator_stats)
        if stats_summary:
            facts.append({"title": "Decorator Statistics:", "value": stats_summary})

    # Add extra facts (excluding retry_metadata and decorator_stats as they're already handled)
    for key, value in flow_run_info.extra_facts.items():
        if key not in ['retry_metadata', 'decorator_stats']:  # Skip already handled items
            facts.append({"title": f"{key}:", "value": str(value)})

    return facts


def _format_retry_summary(retry_metadata: Dict[str, Any]) -> str:
    """
    Format retry metadata into a readable summary string.
    
    Args:
        retry_metadata: Retry metadata from retry decorator
        
    Returns:
        Formatted string with retry history
    """
    if not retry_metadata:
        return ""
    
    lines = []
    
    # Add summary header
    total_attempts = retry_metadata.get('total_attempts', 0)
    max_attempts = retry_metadata.get('max_attempts', 0)
    backoff = retry_metadata.get('backoff_strategy', 'unknown')
    
    if retry_metadata.get('all_failed'):
        lines.append(f"❌ All {total_attempts}/{max_attempts} attempts failed ({backoff} backoff)")
    else:
        succeeded_on = retry_metadata.get('succeeded_on_attempt', total_attempts)
        lines.append(f"✅ Succeeded on attempt {succeeded_on}/{max_attempts} ({backoff} backoff)")
    
    lines.append("")  # Blank line
    
    # Add each attempt's details
    retry_history = retry_metadata.get('retry_history', [])
    for attempt_info in retry_history:
        attempt_num = attempt_info.get('attempt', 0)
        status = attempt_info.get('status', 'unknown')
        error = attempt_info.get('error')
        duration = attempt_info.get('duration', 0)
        next_delay = attempt_info.get('next_retry_delay')
        
        if status == 'success':
            lines.append(f"  Attempt {attempt_num}: ✅ Success ({duration:.1f}s)")
        else:
            lines.append(f"  Attempt {attempt_num}: ❌ {error} ({duration:.1f}s)")
            if next_delay is not None:
                lines.append(f"    ⏳ Waited {next_delay:.1f}s before retry")
    
    return "\\n".join(lines)


def _format_decorator_stats(decorator_stats: Dict[str, Any]) -> str:
    """
    Format decorator statistics into a readable summary string.
    
    Args:
        decorator_stats: Statistics from decorators (retry, cache, timeout)
        
    Returns:
        Formatted string with statistics
    """
    if not decorator_stats:
        return ""
    
    lines = []
    
    # Format retry stats
    if 'retry' in decorator_stats:
        retry_stats = decorator_stats['retry']
        total_attempts = retry_stats.get('total_attempts', 0)
        retry_count = retry_stats.get('retry_count', 0)
        succeeded_on = retry_stats.get('succeeded_on_attempt')
        backoff = retry_stats.get('backoff_strategy', 'unknown')
        all_failed = retry_stats.get('all_failed', False)
        
        if all_failed:
            lines.append(f"📊 Retry: {total_attempts} attempts (all failed, {backoff} backoff)")
        elif retry_count > 0:
            lines.append(f"📊 Retry: Succeeded on attempt {succeeded_on}/{total_attempts} ({backoff} backoff)")
        else:
            lines.append(f"📊 Retry: Succeeded on first attempt (no retries needed)")
    
    # Format cache stats
    if 'cache' in decorator_stats:
        cache_stats = decorator_stats['cache']
        summary = cache_stats.get('summary', {})
        total_hits = summary.get('total_hits', 0)
        total_misses = summary.get('total_misses', 0)
        hit_rate = summary.get('hit_rate', '0%')
        
        if total_hits > 0 or total_misses > 0:
            lines.append(f"💾 Cache: {total_hits} hits, {total_misses} misses ({hit_rate} hit rate)")
            
            # Add per-function breakdown if available
            functions = cache_stats.get('functions', {})
            if functions:
                for func_name, func_stats in functions.items():
                    hits = func_stats.get('hits', 0)
                    misses = func_stats.get('misses', 0)
                    total = hits + misses
                    func_hit_rate = f"{(hits/total*100):.1f}%" if total > 0 else "0%"
                    lines.append(f"   • {func_name}: {hits}/{total} ({func_hit_rate})")
    
    # Format timeout stats
    if 'timeout' in decorator_stats:
        timeout_stats = decorator_stats['timeout']
        duration = timeout_stats.get('duration_seconds', 0)
        threshold = timeout_stats.get('timeout_threshold', 0)
        timed_out = timeout_stats.get('timed_out', False)
        pct_used = timeout_stats.get('percentage_used', '0%')
        
        if timed_out:
            lines.append(f"⏱️  Timeout: EXCEEDED ({duration:.1f}s / {threshold}s)")
        else:
            lines.append(f"⏱️  Timeout: {duration:.1f}s / {threshold}s ({pct_used} used)")
    
    return "\\n".join(lines)


def build_adaptive_card(alert_metadata: AlertMetadata, facts: List[Dict[str, str]]) -> Dict[str, Any]:
    """Build the Teams adaptive card payload."""
    return {
        "type": "message",
        "attachments": [
            {
                "contentType": "application/vnd.microsoft.card.adaptive",
                "content": {
                    "$schema": "https://adaptivecards.io/schemas/adaptive-card.json",
                    "type": "AdaptiveCard",
                    "version": "1.4",
                    "body": [
                        {
                            "type": "TextBlock",
                            "text": alert_metadata.title,
                            "weight": "Bolder",
                            "size": "Large",
                            "color": alert_metadata.status_color,
                        },
                        {
                            "type": "FactSet",
                            "facts": facts,
                        },
                    ],
                },
            }
        ],
    }


def _post_adaptive_card(webhook: str, adaptive_card: Dict[str, Any]) -> bool:
    """Post an adaptive card to a Teams webhook."""
    logger.debug("Sending adaptive card to webhook")

    if not webhook:
        logger.warning("Webhook URL not set.")
        return False

    try:
        resp = requests.post(webhook, json=adaptive_card, timeout=10, verify=False)
        if resp.status_code not in (200, 201):
            logger.warning(f"HTTP {resp.status_code}: {resp.text}")
            return False
        return True
    except Exception as e:
        logger.error(f"Exception sending adaptive card: {e}")
        return False


def send_flow_run_alert(
    flow_name: str,
    flow_run_name: str,
    flow_run_id: Optional[str] = None,
    flow_run_exception: Optional[Any] = None,
    flow_run_duration: Optional[float] = None,
    flow_run_state: Optional[str] = None,
    start_time: Optional[datetime] = None,
    extra: Optional[Dict[str, Any]] = None,
    webhook_url: Optional[str] = None,
    config: Optional[NotifyConfig] = None,
    notify_on_success: bool = False,
) -> bool:
    """Send a notification for a flow run.

    Args:
        flow_name: Name of the flow/function.
        flow_run_name: Name of the flow run (auto-generated).
        flow_run_id: Flow run id.
        flow_run_exception: Exception occurred during the flow run.
        flow_run_duration: Duration in seconds (optional, will be calculated if not provided).
        flow_run_state: State of the flow run.
        start_time: When the flow run started.
        extra: Optional dict of additional facts.
        webhook_url: Webhook URL (overrides config).
        config: NotifyConfig instance (uses default if not provided).
        notify_on_success: Whether to send alerts for successful runs.

    Returns:
        True if an alert POST succeeded, False otherwise.
    """
    logger.debug("Preparing to send alert for the flow run")

    # Use default config if not provided
    if config is None:
        config = get_default_config()

    # Gather context values as fallback
    context_id, context_duration, context_state, context_start = gather_flow_run_metadata_from_context()

    # Determine if we're in a Prefect context
    is_prefect_context = context_id is not None

    # Use context values as fallback
    flow_run_id = flow_run_id or context_id
    flow_run_duration = flow_run_duration or context_duration
    flow_run_state = flow_run_state or context_state
    start_time = start_time or context_start

    # Create flow run info object
    flow_run_info = FlowRunMetadata(
        flow_name=flow_name,
        flow_run_name=flow_run_name,
        flow_run_id=flow_run_id,
        state=flow_run_state,
        duration_seconds=flow_run_duration,
        start_time=start_time,
        exception=flow_run_exception,
        extra_facts=extra or {}
    )

    # Determine alert type and build Adaptive card accordingly
    alert_metadata = determine_alert_metadata(flow_run_info, config, notify_on_success)
    
    # If no alert should be sent, return early
    if alert_metadata is None:
        logger.debug(f"No alert needed for flow '{flow_run_name}'")
        return True

    facts = build_fact_list(flow_run_info, alert_metadata, config, is_prefect_context)
    adaptive_card = build_adaptive_card(alert_metadata, facts)

    # Send alert
    webhook = (webhook_url or config.webhook_url or "").strip()
    success = _post_adaptive_card(webhook, adaptive_card)

    if success:
        logger.info(f"Sent alert for flow '{flow_run_name}' - Status: {alert_metadata.status_value}.")
    else:
        logger.warning(f"Failed to send alert for flow '{flow_run_name}'.")

    return success
