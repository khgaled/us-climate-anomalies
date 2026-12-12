# Open-Meteo Historical Weather (ERA5) client.
import logging
import random
import time
import httpx
from typing import Any, Dict, Optional

log = logging.getLogger("open_meteo_client")

DAILY_VARS = [
    "temperature_2m_max",
    "temperature_2m_min",
    "temperature_2m_mean",
    "precipitation_sum",
]

class ApiError(RuntimeError):
    """Non-retryable problem: bad request, malformed payload, daily quota gone."""

class OpenMeteoClient:
    def __init__(
        self,
        base_url: str,
        email: str,
        timeout: float,
        max_attempts: int,
        pause_seconds: float,
        timezone: str = "auto",  # one rule for every city; document it in the README
        transport: Optional[httpx.BaseTransport] = None,  # lets tests inject a fake
    ):
        self.base_url = base_url
        self.max_attempts = max_attempts
        self.pause_seconds = pause_seconds
        self.timezone = timezone
        # One Client reuses the TCP/TLS connection across ~180 requests.
        self._http = httpx.Client(
            headers={"User-Agent": f"us-climate-anomaly-pipeline ({email})"},
            timeout=timeout,
            transport=transport,
        )

    def fetch_weather_data(
        self, latitude: float, longitude: float, start_date: str, end_date: str
    ) -> Dict[str, Any]:
        params = {
            "latitude": latitude,
            "longitude": longitude,
            "start_date": start_date,
            "end_date": end_date,
            "daily": ",".join(DAILY_VARS),
            "models": "era5",
            "timezone": self.timezone,  # required by the API when daily vars are requested
        }

        for attempt in range(1, self.max_attempts + 1):
            started = time.monotonic()
            retry_after = None
            try:
                resp = self._http.get(self.base_url, params=params)
                status = resp.status_code
                log.info("request lat=%s lon=%s range=%s..%s attempt=%d status=%d secs=%.2f",
                         latitude, longitude, start_date, end_date, attempt, status,
                         time.monotonic() - started)

                if status == 200:
                    payload = resp.json()
                    self._check_payload(payload, start_date, end_date)
                    time.sleep(self.pause_seconds)  # pace the NEXT call
                    return payload

                reason = self._reason(resp)
                if status == 429:
                    low = reason.lower()
                    # Hourly/daily quotas will not reset inside a retry loop: stop now.
                    # Because the pipeline is idempotent, simply re-run later.
                    if "daily" in low or "hourly" in low:
                        raise ApiError(f"quota reached, re-run later: {reason}")
                    retry_after = self._retry_after(resp)
                    if retry_after is None and "minute" in low:
                        # The API says "try again in one minute". Exponential backoff
                        # (2+4+8+16s) would exhaust the attempts before the window resets.
                        retry_after = 61.0
                elif status < 500:
                    raise ApiError(f"HTTP {status}: {reason}")  # 4xx: our fault, don't retry
                log.warning("retryable status=%d reason=%s", status, reason)

            except (httpx.RequestError, ValueError) as e:
                # RequestError covers timeouts/connection resets; ValueError covers
                # a body that is not valid JSON (e.g. a gateway error page).
                log.warning("retryable error attempt=%d err=%r", attempt, e)

            if attempt < self.max_attempts:
                time.sleep(self._backoff(attempt, retry_after))

        raise ApiError(f"gave up after {self.max_attempts} attempts "
                       f"(lat={latitude}, lon={longitude}, {start_date}..{end_date})")

    # ---- helpers -------------------------------------------------------
    @staticmethod
    def _backoff(attempt: int, retry_after: Optional[float]) -> float:
        if retry_after is not None:
            return retry_after
        # 2s, 4s, 8s ... capped at 60s, plus jitter so retries don't synchronize.
        return min(60.0, 2.0 ** attempt) + random.uniform(0, 1)

    @staticmethod
    def _retry_after(resp: httpx.Response) -> Optional[float]:
        try:
            return float(resp.headers["Retry-After"])
        except (KeyError, ValueError):
            return None

    @staticmethod
    def _reason(resp: httpx.Response) -> str:
        try:
            return str(resp.json().get("reason", resp.text[:200]))
        except ValueError:
            return resp.text[:200]

    @staticmethod
    def _check_payload(payload: Any, start_date: str, end_date: str) -> None:
        """Raise ValueError (retryable) only for non-JSON; ApiError for wrong shape."""
        if not isinstance(payload, dict):
            raise ApiError("payload is not a JSON object")
        if payload.get("error"):
            raise ApiError(f"API reported error: {payload.get('reason')}")
        daily = payload.get("daily")
        if not isinstance(daily, dict) or "time" not in daily:
            raise ApiError("payload missing daily.time")
        n = len(daily["time"])
        for v in DAILY_VARS:
            # A length mismatch would silently misalign dates and values.
            if v not in daily or len(daily[v]) != n:
                raise ApiError(f"daily.{v} missing or length != len(time)")
        if "latitude" not in payload or "longitude" not in payload:
            raise ApiError("payload missing latitude/longitude")