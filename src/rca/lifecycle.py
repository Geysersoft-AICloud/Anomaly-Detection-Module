import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from threading import Lock

from src import config

logger = logging.getLogger(__name__)

FIRING = "firing"
RESOLVED = "resolved"


@dataclass
class _Episode:
    episode_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    fired: bool = False
    since: float | None = None
    last_seen: float | None = None


_episodes: dict[tuple, _Episode] = {}
_lock = Lock()


def reset_state():
    with _lock:
        _episodes.clear()


def parse_event_time(event_time: str) -> float | None:
    try:
        dt = datetime.strptime(event_time, "%Y-%m-%d %H:%M:%S.%f")
        return dt.replace(tzinfo=timezone.utc).timestamp()
    except (TypeError, ValueError):
        return None


def _is_stale(episode: _Episode, now: float) -> bool:
    if episode.last_seen is None:
        return False
    return (now - episode.last_seen) > config.RCA_SAMPLE_STALE_SECONDS


def evaluate(node_id: str, gpu_id: str, rule, gpu_state: dict, now: float) -> tuple[str | None, str | None]:
    key = (node_id, gpu_id, rule.rule_id)
    with _lock:
        episode = _episodes.get(key)

        if episode is None:
            if not rule.check(gpu_state):
                return None, None
            episode = _Episode(since=now, last_seen=now)
            _episodes[key] = episode

        stale = _is_stale(episode, now)
        episode.last_seen = now

        if not episode.fired:
            transition = _advance_pending(key, episode, rule, gpu_state, now, stale)
        else:
            transition = _advance_firing(key, episode, rule, gpu_state, now, stale)

        return transition, (episode.episode_id if transition else None)


def _advance_pending(key, episode, rule, gpu_state, now, stale) -> str | None:
    if not rule.check(gpu_state):
        del _episodes[key]
        return None

    if stale or episode.since is None:
        episode.since = now
        return None

    for_seconds = config.RCA_RULE_FOR_SECONDS if rule.for_seconds is None else rule.for_seconds
    if (now - episode.since) < for_seconds:
        return None

    episode.fired = True
    episode.since = None
    return FIRING


def _advance_firing(key, episode, rule, gpu_state, now, stale) -> str | None:
    if not rule.resolved_check(gpu_state):
        episode.since = None
        return None

    if stale or episode.since is None:
        episode.since = now
        return None

    if (now - episode.since) < config.RCA_RULE_RESOLVE_FOR_SECONDS:
        return None

    del _episodes[key]
    return RESOLVED
