# ==============================================================================
# nexgen.py - NexGenBots download API (optional)
# ==============================================================================
# Downloads YouTube audio/video through the NexGenBots API instead of yt-dlp,
# which takes load off the cookie account. Used only when NEXGEN_API_KEY is
# set; if the API fails or its daily quota runs out, the bot falls back to
# yt-dlp + cookies. Get a key at https://console.nexgenbots.xyz
#
# API: GET {API_URL}/song/{id}?api={key}   (audio)
#      GET {VIDEO_API_URL}/video/{id}?api={key}   (video)
#   -> {"status": "done" | "downloading" | ..., "link": "<file url>"}
# ==============================================================================

import asyncio
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

import aiohttp

from HasiiMusic import config, logger

_IST = timezone(timedelta(hours=5, minutes=30))  # NexGen quotas reset at midnight IST


def _seconds_until_ist_midnight() -> float:
    now = datetime.now(_IST)
    midnight = (now + timedelta(days=1)).replace(hour=0, minute=0, second=5, microsecond=0)
    return (midnight - now).total_seconds()


class NexGenApi:
    POLL_SECONDS = 4
    MAX_POLLS = 10
    CHUNK = 128 * 1024

    def __init__(self):
        self.api_key = config.NEXGEN_API_KEY
        self.api_url = config.NEXGEN_API_URL.rstrip("/")
        self.video_api_url = config.NEXGEN_VIDEO_API_URL.rstrip("/")
        self._paused_until = 0.0  # monotonic time; set when the quota is used up
        if self.api_key:
            logger.info("🎵 NexGen download API enabled (yt-dlp + cookies as fallback).")

    @property
    def enabled(self) -> bool:
        return bool(self.api_key) and time.monotonic() >= self._paused_until

    OUTAGE_PAUSE = 1800  # seconds to stop trying after the API is unreachable

    def _pause_for_outage(self, reason: str) -> None:
        # Don't make every song wait for a dead server; try again later
        self._paused_until = time.monotonic() + self.OUTAGE_PAUSE
        logger.warning(
            f"⚠️ NexGen API unreachable ({reason}); paused for {self.OUTAGE_PAUSE // 60} min. "
            "Using yt-dlp + cookies meanwhile."
        )

    def _pause_for_quota(self, reason: str) -> None:
        wait = _seconds_until_ist_midnight()
        self._paused_until = time.monotonic() + wait
        logger.warning(
            f"⚠️ NexGen API paused until the daily reset (~{wait / 3600:.1f}h): {reason}. "
            "Using yt-dlp + cookies meanwhile."
        )

    async def download(self, video_id: str, video: bool = False) -> Optional[str]:
        """Download through the API. Returns the file path, or None to fall back to yt-dlp."""
        if not self.enabled:
            return None
        endpoint = (
            f"{self.video_api_url}/video/{video_id}" if video else f"{self.api_url}/song/{video_id}"
        )
        # Fail fast if the server can't be reached; a song shouldn't wait a minute
        timeout = aiohttp.ClientTimeout(total=60, sock_connect=10)
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                for _ in range(self.MAX_POLLS):
                    async with session.get(
                        endpoint, params={"api": self.api_key}, headers={"Accept": "application/json"}
                    ) as resp:
                        status_code = resp.status
                        try:
                            data = await resp.json(content_type=None)
                        except Exception:
                            data = {}
                    if not isinstance(data, dict):
                        data = {}
                    message = str(data.get("message") or data.get("error") or data.get("detail") or "")

                    if status_code in (401, 403, 429) or any(
                        w in message.lower() for w in ("limit", "quota", "exceed", "expired", "invalid")
                    ):
                        self._pause_for_quota(f"HTTP {status_code} {message}".strip())
                        return None
                    if status_code != 200:
                        logger.warning(f"⚠️ NexGen API HTTP {status_code} for {video_id}: {message}")
                        return None

                    status = data.get("status")
                    if status == "done" and data.get("link"):
                        return await self._save(session, video_id, data["link"], video)
                    if status == "downloading":
                        await asyncio.sleep(self.POLL_SECONDS)
                        continue
                    logger.warning(f"⚠️ NexGen API status '{status}' for {video_id}: {message}")
                    return None
                logger.warning(f"⚠️ NexGen API still preparing {video_id}; using yt-dlp instead.")
        except (aiohttp.ClientConnectionError, asyncio.TimeoutError) as e:
            self._pause_for_outage(f"{type(e).__name__}: {e}".rstrip(": "))
        except Exception as e:
            logger.warning(f"⚠️ NexGen API error for {video_id}: {type(e).__name__}: {e}")
        return None

    async def _save(self, session: aiohttp.ClientSession, video_id: str, link: str, video: bool) -> Optional[str]:
        # Write to a .part file first so a half-written file is never picked up as cached
        final = f"downloads/{video_id}.{'mp4' if video else 'mp3'}"
        part = final + ".part"
        os.makedirs("downloads", exist_ok=True)
        try:
            async with session.get(link, timeout=aiohttp.ClientTimeout(total=300)) as resp:
                if resp.status != 200:
                    logger.warning(f"⚠️ NexGen file download HTTP {resp.status} for {video_id}")
                    return None
                with open(part, "wb") as f:
                    async for chunk in resp.content.iter_chunked(self.CHUNK):
                        f.write(chunk)
            os.replace(part, final)
            return final
        except Exception as e:
            logger.warning(f"⚠️ NexGen file download failed for {video_id}: {type(e).__name__}: {e}")
            try:
                os.remove(part)
            except OSError:
                pass
            return None
