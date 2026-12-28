"""Directory sync: a removal in the directory reaches a signed-in user within one interval
(#83, I-5, ADR 0011 decision 9).

Sign-in already takes groups from the directory. Between sign-ins nothing did, so a user removed
from a group, disabled or deleted kept their access until the session ended. This job closes the
gap for the only people it matters for, those with a live session:

- in the directory: their groups become the directory's;
- disabled or gone: their sessions end.

It never writes `app_user.status`. The provider already refuses a disabled user at sign-in; a
status written here would keep them out after the directory enables them again, because a user
without a session is never looked at.

If the directory cannot be reached the run stops and changes nothing more: an outage is not a
removal.

Owner: Keystone (Rajesh).
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Protocol
from uuid import UUID

_log = logging.getLogger("utinix.keystone.directory")

# identity.user_group.external_id holds at most 255 characters.
_PATH: Final = re.compile(r"^(?=.{2,255}$)(/[^/\x00-\x1f]+)+$")


def group_paths(raw: Iterable[object]) -> frozenset[str]:
    """The full directory paths in `raw` (`/north/billing`); anything else maps to nothing."""
    return frozenset(g for g in raw if isinstance(g, str) and _PATH.fullmatch(g))


@dataclass(frozen=True, slots=True)
class DirectoryUser:
    """One person as the directory has them now. `groups` are full paths."""

    subject: str
    enabled: bool
    groups: frozenset[str]


class Directory(Protocol):
    """The organisation's directory, read over a back channel."""

    async def find(self, subject: str) -> DirectoryUser | None:
        """The person with this subject; None only if the directory says there is none.

        Raises `ConnectionError` when it cannot be reached or refuses this client.
        """
        ...


class DirectorySyncStore(Protocol):
    """What the job needs from Vault. Each call is one organisation's, and safe to repeat."""

    async def live_subjects(self, org_id: UUID) -> frozenset[str]:
        """Subjects with at least one session that has not ended."""
        ...

    async def sync_groups(self, org_id: UUID, subject: str, groups: frozenset[str]) -> None:
        """Make the user's directory groups exactly `groups` (full paths, matched on
        `external_id`; unknown ones map to nothing). Local groups stay."""
        ...

    async def end_user_sessions(self, org_id: UUID, subject: str) -> int:
        """End every session of this user; how many there were."""
        ...


@dataclass(frozen=True, slots=True)
class SyncReport:
    synced: int
    signed_out: int  # people, not sessions
    complete: bool  # False: the directory or the store failed part of the way


async def sync_directory(
    org_id: UUID, directory: Directory, store: DirectorySyncStore
) -> SyncReport:
    """One run over everyone who is signed in. Logs counts only, never who (I-1)."""
    synced = signed_out = 0
    complete = True
    try:
        for subject in sorted(await store.live_subjects(org_id)):
            user = await directory.find(subject)
            if user is None or not user.enabled:
                await store.end_user_sessions(org_id, subject)
                signed_out += 1
            else:
                await store.sync_groups(org_id, subject, user.groups)
                synced += 1
    except ConnectionError:
        complete = False
    counts = {"utinix.synced": synced, "utinix.signed_out": signed_out}
    if complete:
        _log.info("keystone.directory_sync.completed", extra=counts)
    else:
        _log.warning("keystone.directory_sync.incomplete", extra=counts)
    return SyncReport(synced, signed_out, complete)


async def run_directory_sync(
    org_id: UUID,
    directory: Directory,
    store: DirectorySyncStore,
    *,
    interval: timedelta,
    stop: asyncio.Event,
) -> None:
    """Sync now and then every `interval`, until `stop` is set. A failed run is tried again."""
    if interval <= timedelta(0):
        raise ValueError("the sync interval must be positive")
    while not stop.is_set():
        await sync_directory(org_id, directory, store)
        try:
            await asyncio.wait_for(stop.wait(), interval.total_seconds())
        except TimeoutError:
            continue


__all__ = [
    "Directory",
    "DirectorySyncStore",
    "DirectoryUser",
    "SyncReport",
    "group_paths",
    "run_directory_sync",
    "sync_directory",
]
