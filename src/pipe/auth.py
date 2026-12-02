import hmac

from src import config


def ingest_token_ok(headers) -> bool:
    if not config.INGEST_TOKEN:
        return True
    supplied = ""
    auth = headers.get("Authorization", "") or ""
    if auth.lower().startswith("bearer "):
        supplied = auth[7:].strip()
    if not supplied:
        supplied = (headers.get("X-AAE-Token", "") or "").strip()
    if not supplied:
        return False
    return hmac.compare_digest(supplied.encode("utf-8"), config.INGEST_TOKEN.encode("utf-8"))


def ingest_headers() -> dict:
    if not config.INGEST_TOKEN:
        return {}
    return {"X-AAE-Token": config.INGEST_TOKEN}


def read_content_length(headers) -> int | None:
    try:
        return int(headers.get("Content-Length", "0"))
    except (TypeError, ValueError):
        return None
