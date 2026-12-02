import json
import logging
import smtplib
import threading
from datetime import datetime, timezone
from email.message import EmailMessage
from urllib.request import Request, urlopen

from src import config

logger = logging.getLogger(__name__)


def _smtp_configured() -> bool:
    return bool(config.NOTIFY_SMTP_HOST and config.NOTIFY_SMTP_TO)


def is_configured() -> bool:
    return bool(config.NOTIFY_WEBHOOK_URL) or _smtp_configured()


def _render_text(subject: str, text: str, level: str, fields: dict | None) -> str:
    lines = [f"[{level.upper()}] {subject}"]
    if text:
        lines.append(str(text))
    for key, value in (fields or {}).items():
        lines.append(f"{key}: {value}")
    return "\n".join(lines)


def _send_webhook(subject, text, level, fields, sent_at) -> bool:
    body = {
        "text": _render_text(subject, text, level, fields),
        "aae": {"subject": subject, "level": level, "fields": fields or {}, "sent_at": sent_at},
    }
    req = Request(
        config.NOTIFY_WEBHOOK_URL,
        data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlopen(req, timeout=config.NOTIFY_TIMEOUT_SECONDS) as resp:
        resp.read()
        return 200 <= resp.status < 300


def _send_smtp(subject, text, level, fields) -> bool:
    recipients = [r.strip() for r in config.NOTIFY_SMTP_TO.split(",") if r.strip()]
    if not recipients:
        return False
    msg = EmailMessage()
    msg["Subject"] = f"[AAE][{level.upper()}] {subject}"
    msg["From"] = config.NOTIFY_SMTP_FROM or config.NOTIFY_SMTP_USER
    msg["To"] = ", ".join(recipients)
    msg.set_content(_render_text(subject, text, level, fields))

    with smtplib.SMTP(
        config.NOTIFY_SMTP_HOST, config.NOTIFY_SMTP_PORT, timeout=config.NOTIFY_TIMEOUT_SECONDS
    ) as smtp:
        if config.NOTIFY_SMTP_STARTTLS:
            smtp.starttls()
        if config.NOTIFY_SMTP_USER:
            smtp.login(config.NOTIFY_SMTP_USER, config.NOTIFY_SMTP_PASSWORD)
        smtp.send_message(msg, to_addrs=recipients)
    return True


def notify(subject: str, text: str, level: str = "info", fields: dict | None = None) -> bool:
    if not is_configured():
        logger.debug("notify_disabled subject=%s level=%s", subject, level)
        return True

    sent_at = datetime.now(timezone.utc).isoformat()
    sent = False

    if config.NOTIFY_WEBHOOK_URL:
        try:
            if _send_webhook(subject, text, level, fields, sent_at):
                sent = True
                logger.info("notify_webhook_ok subject=%s level=%s", subject, level)
            else:
                logger.warning("notify_webhook_bad_status subject=%s", subject)
        except Exception as exc:
            logger.error("notify_webhook_failed subject=%s err=%s", subject, exc)

    if _smtp_configured():
        try:
            if _send_smtp(subject, text, level, fields):
                sent = True
                logger.info("notify_smtp_ok subject=%s level=%s", subject, level)
        except Exception as exc:
            logger.error("notify_smtp_failed subject=%s err=%s", subject, exc)

    return sent


def notify_async(subject: str, text: str, level: str = "info", fields: dict | None = None) -> threading.Thread:
    thread = threading.Thread(
        target=notify, args=(subject, text, level, fields), daemon=True, name="notify",
    )
    thread.start()
    return thread
