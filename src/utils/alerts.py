"""Webhook alerting & Airflow callback utilities (secret-safe)."""

import json
import logging
import os
from datetime import datetime, timezone

import requests

logger = logging.getLogger(__name__)


def _post_webhook(url: str, payload: dict, channel: str) -> bool:
    """Send JSON payload to webhook URL without ever logging the secret URL."""
    if not url:
        logger.info("%s webhook not configured; alert skipped.", channel)
        return False
    try:
        resp = requests.post(url, json=payload, timeout=10)
        resp.raise_for_status()
        logger.info("%s alert delivered (HTTP %s).", channel, resp.status_code)
        return True
    except requests.RequestException as exc:
        logger.error("%s alert delivery failed: %s", channel, type(exc).__name__)
        return False


def send_alert(message: str, severity: str = "CRITICAL") -> dict:
    """Dispatch alert message to configured Discord and/or Slack webhooks."""
    ts = datetime.now(timezone.utc).isoformat()
    discord_payload = {
        "content": (
            f"🚨 **[{severity}] NYC TAXI PIPELINE ALERT**\n"
            f"{message}\n"
            f"_Timestamp (UTC): {ts}_"
        )
    }
    slack_payload = {
        "text": (
            f":rotating_light: *[{severity}] NYC TAXI PIPELINE ALERT*\n"
            f"{message}\n"
            f"_Timestamp (UTC): {ts}_"
        )
    }
    results = {
        "discord": _post_webhook(
            os.getenv("DISCORD_WEBHOOK_URL", ""), discord_payload, "Discord"
        ),
        "slack": _post_webhook(
            os.getenv("SLACK_WEBHOOK_URL", ""), slack_payload, "Slack"
        ),
    }
    logger.info("Alert dispatch results: %s", json.dumps(results))
    return results


def task_failure_callback(context: dict) -> None:
    """Airflow callback triggered when a task fails permanently."""
    ti = context.get("ti")
    exc = context.get("exception")
    msg = (
        f"DAG: `{getattr(ti, 'dag_id', 'unknown')}`\n"
        f"Task: `{getattr(ti, 'task_id', 'unknown')}`\n"
        f"Run: `{getattr(ti, 'run_id', 'unknown')}`\n"
        f"Error: `{str(exc)[:400]}`"
    )
    send_alert(msg, severity="CRITICAL")


def task_retry_callback(context: dict) -> None:
    """Airflow callback triggered when a task enters retry state."""
    ti = context.get("ti")
    msg = (
        f"DAG: `{getattr(ti, 'dag_id', 'unknown')}`\n"
        f"Task: `{getattr(ti, 'task_id', 'unknown')}`\n"
        f"Run: `{getattr(ti, 'run_id', 'unknown')}`\n"
        "Status: Task entering retry attempt."
    )
    send_alert(msg, severity="WARNING")


def dag_failure_callback(context: dict) -> None:
    """Airflow callback triggered when a DAG run fails."""
    dag_run = context.get("dag_run")
    logger.error(
        "DAG run failed: dag_id=%s run_id=%s",
        getattr(dag_run, "dag_id", "unknown"),
        getattr(dag_run, "run_id", "unknown"),
    )
