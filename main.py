import os
import io
import re
import csv
import json
import time
import gzip
import zipfile
import asyncio
import aiohttp
import requests
import pandas as pd
from datetime import datetime, timedelta, timezone
from urllib.parse import quote
from aiohttp import ClientTimeout
from yarl import URL
from tqdm.asyncio import tqdm_asyncio
import base64
from email.message import EmailMessage
from io import BytesIO

# ==========================================================
# WHAT THIS IS
# ==========================================================
# Telenor sibling to the 1NCE overconsumption script (daily_sim_report.py),
# restructured to match that script's shape: env-var credentials, a 31-day
# trailing usage window (T31 -> T1) compared against the Zenduit data plan,
# an in-memory Excel report, and the same Gmail delivery.
#
# THE PLATFORM: Telenor (serviceportal.telenorconnexion.com) runs on
# Ericsson IoT Accelerator, white-labeled by Aeris. Docs live at
# https://iotdeveloper.aeris.net.
#   1) Auth:          POST /iot/api/auth/token           (OAuth2 password grant)
#   2) Subscribers:   GET  /iot/api/subscriptions/details (cursor-paginated)
#   3) Usage:         Business Analytics Report API — a REPORT-FILE pattern:
#                      GET /usages (list files for a day) -> GET /usages/{id}
#                      (download the file, which is a ZIP containing a CSV).
#   4) AccountId / account name mapping: sourced from Zoho Analytics (two
#      views — "Zenduit Devices" and "Accounts"), same as the 1NCE script's
#      Zenduit-side data, since Telenor devices aren't provisioned in the
#      Zenduit admin API the 1NCE script talks to.
#
# CONFIRMED 23 Dec 2026 from a live usage file: it is ';'-separated with a
# banner above the header, has IMSI (no ICCID) and UPLOADED_DATA(B) /
# DOWNLOADED_DATA(B) in bytes. Usage is therefore joined to SIMs on IMSI.
#
# ⚠️ STILL UNCONFIRMED:
#   - Which of the two candidate company query values
#     (TELENOR_COMPANY_QUERY) is correct for this account.
# ==========================================================

# ==========================================================
# GMAIL CONFIG (GLOBAL) — OAuth2 via the Gmail REST API, not an app
# password. Same client/refresh token as the 1NCE/FloLive/Monogoto repos
# (gmail.send scope) — reuse those secret values here, no new token needed.
# ==========================================================
GMAIL_TOKEN_URL = "https://oauth2.googleapis.com/token"

EMAIL_SENDER = os.getenv("GMAIL_USERNAME")
GMAIL_CLIENT_ID = os.getenv("GMAIL_CLIENT_ID")
GMAIL_CLIENT_SECRET = os.getenv("GMAIL_CLIENT_SECRET")
GMAIL_REFRESH_TOKEN = os.getenv("GMAIL_REFRESH_TOKEN")

EMAIL_TO = [
    "nandhinipv@zenduit.com", "nikithavinod@zenduit.com", "abidali@gofleet.com",
    "amaansardar@zenduit.com","yaseenshafiq@gofleet.com", "rizamae@gofleet.com",
]

_missing_gmail = [
    name for name, value in (
        ("GMAIL_USERNAME", EMAIL_SENDER),
        ("GMAIL_CLIENT_ID", GMAIL_CLIENT_ID),
        ("GMAIL_CLIENT_SECRET", GMAIL_CLIENT_SECRET),
        ("GMAIL_REFRESH_TOKEN", GMAIL_REFRESH_TOKEN),
    ) if not value
]
if _missing_gmail:
    raise RuntimeError(
        f"❌ Gmail OAuth credentials not found in environment variables: {_missing_gmail}. "
        f"This script no longer uses GMAIL_PASS (app password) — reuse the same "
        f"GMAIL_CLIENT_ID/GMAIL_CLIENT_SECRET/GMAIL_REFRESH_TOKEN secret values already "
        f"set up for the 1NCE/FloLive/Monogoto repos."
    )

# ==========================================================
# TELENOR / AERIS CONFIG
# ==========================================================
AERIS_BASE = "https://iot-api.aeris.com/iot/api"
AERIS = {
    "token_url": f"{AERIS_BASE}/auth/token",
    "subscriptions_url": f"{AERIS_BASE}/subscriptions/details",
    "analytics_base": f"{AERIS_BASE}/business-analytics-service/v1",
    # Fixed public value confirmed from the Auth API docs — not something
    # you generate or request from Telenor.
    "client_id": "cm-public-api-client",
    # Your Service Portal login (or a dedicated service-account login).
    "username": os.getenv("TELENOR_USERNAME"),
    "password": os.getenv("TELENOR_PASSWORD"),
}
if not AERIS["username"] or not AERIS["password"]:
    raise RuntimeError("❌ Telenor credentials not found in environment variables "
                        "(TELENOR_USERNAME / TELENOR_PASSWORD)")

# Company / customer number used to build the REQUIRED `q` filter on the
# Subscription Search API (q expressions use a double equals, e.g.
# "company==01001566"). Two candidates showed up during discovery —
# "01001566" (from the Service Portal URL) and "01001155" (referenced in
# custom role names). Override via env var if the default is wrong.
COMPANY_QUERY = os.getenv("TELENOR_COMPANY_QUERY") or "01001566"

PAGE_LIMIT = 10000  # Subscription Search API's documented max for `limit`
USAGE_CONCURRENCY = 2  # concurrent day-fetches against the usage report API (4 hit HTTP 429)
USAGE_HTTP_RETRIES = 6  # per request, on 429 / 5xx / network errors

# ==========================================================
# ZOHO ANALYTICS CONFIG — same source as the 1NCE/FloLive scripts use for
# Zenduit-side data (no calls to Zenduit's own website/API for Telenor).
# ==========================================================
ZOHO_ANALYTICS_DOMAIN = os.getenv("ZOHO_ANALYTICS_DOMAIN", "analyticsapi.zoho.com")
ZOHO_ACCOUNTS_DOMAIN = os.getenv("ZOHO_ACCOUNTS_DOMAIN", "accounts.zoho.com")
ZOHO_ANALYTICS_API = f"https://{ZOHO_ANALYTICS_DOMAIN}/restapi/v2"
ZOHO_ORG_ID = os.getenv("ZOHO_ORG_ID", "67409019")
ZOHO_ANALYTICS_WORKSPACE_ID = "953790000013364003"
ZOHO_ANALYTICS_ZENDUIT_DEVICES_VIEW_ID = "953790000054827175"   # "Zenduit Devices" view
ZOHO_ANALYTICS_ACCOUNTS_VIEW_ID = "953790000013364024"          # "Accounts" view
ZOHO_ANALYTICS_EXPORT_TIMEOUT_SECONDS = int(os.getenv("ZOHO_ANALYTICS_EXPORT_TIMEOUT_SECONDS", "300"))


def _pick_env(*names):
    """First-match-wins env var lookup that also reports which var supplied
    the value — matters because falling back to generic ZOHO_* (CRM) vars
    authenticates fine but gets rejected by Analytics with INVALID_OAUTHSCOPE."""
    for n in names:
        v = os.environ.get(n)
        if v:
            return v, n
    return None, None


ZOHO_ANALYTICS_CLIENT_ID, _ZOHO_CLIENT_ID_SRC = _pick_env(
    "ZOHO_CLIENT_ID_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_ID", "ZOHO_CLIENT_ID")
ZOHO_ANALYTICS_CLIENT_SECRET, _ZOHO_CLIENT_SECRET_SRC = _pick_env(
    "ZOHO_CLIENT_SECRET_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_SECRET", "ZOHO_CLIENT_SECRET")
ZOHO_ANALYTICS_REFRESH_TOKEN, _ZOHO_REFRESH_TOKEN_SRC = _pick_env(
    "ZOHO_CLIENT_REFRESH_TOKEN_ANALYTICS", "ZOHO_ANALYTICS_REFRESH_TOKEN", "ZOHO_REFRESH_TOKEN")

_ZOHO_ANALYTICS_SPECIFIC = {
    "ZOHO_CLIENT_ID_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_ID",
    "ZOHO_CLIENT_SECRET_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_SECRET",
    "ZOHO_CLIENT_REFRESH_TOKEN_ANALYTICS", "ZOHO_ANALYTICS_REFRESH_TOKEN",
}


def _report_zoho_credential_sources():
    srcs = {
        "client_id": _ZOHO_CLIENT_ID_SRC,
        "client_secret": _ZOHO_CLIENT_SECRET_SRC,
        "refresh_token": _ZOHO_REFRESH_TOKEN_SRC,
    }
    print(f"Zoho credentials sourced from env vars: {srcs}")

    unset = [k for k, v in srcs.items() if v is None]
    if unset:
        print(f"⚠️ No env var found at all for: {unset}. Copy the Zoho env vars from "
              f"daily_sim_report.py's run config if this is a different run config.")
        return

    generic = {k: v for k, v in srcs.items() if v not in _ZOHO_ANALYTICS_SPECIFIC}
    if generic:
        print(f"⚠️ These fell back to GENERIC Zoho env vars rather than Analytics-specific "
              f"ones: {generic}. If those hold Zoho CRM credentials, the export calls below "
              f"will fail with INVALID_OAUTHSCOPE (errorCode 8540).")


# ==========================================================
# SHARED HELPERS
# ==========================================================
def _numeric_fillna(series, fill=0):
    return pd.to_numeric(series, errors="coerce").fillna(fill)


def _iccid_key(value):
    """Key used to match a carrier ICCID to the SIM stored in Zenduit Devices.
    The same SIM is written two ways: 19 digits (as Monogoto and 1NCE report
    it) or 20 digits with the check digit on the end (as it is often typed
    into Zenduit), sometimes with a trailing 'F'. Comparing the first 19
    digits matches both. Checked 23 Dec 2026: exact matching found a device
    for only 150 of 1,104 Monogoto SIMs; this key finds 661."""
    digits = re.sub(r"\D", "", "" if value is None else str(value))
    if len(digits) >= 19:
        return digits[:19]
    return digits or None


def _find_col(df, candidates):
    lower_map = {str(c).lower(): c for c in df.columns if c is not None}
    for cand in candidates:
        if cand.lower() in lower_map:
            return lower_map[cand.lower()]
    return None


# ==========================================================
# AERIS/IoT ACCELERATOR AUTH — OAuth2 "password" grant.
# ==========================================================
async def get_aeris_token():
    async with aiohttp.ClientSession() as session:
        async with session.post(
            AERIS["token_url"],
            data={
                "grant_type": "password",
                "client_id": AERIS["client_id"],
                "username": AERIS["username"],
                "password": AERIS["password"],
            },
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/vnd.dcp-v1+json",
            },
            timeout=ClientTimeout(total=30),
        ) as r:
            if r.status != 200:
                text = await r.text()
                raise RuntimeError(f"Aeris/Telenor auth failed: {r.status} — {text[:500]}")
            data = await r.json()

    token = data.get("access_token")
    if not token:
        raise RuntimeError(f"Aeris/Telenor auth: no access_token in response: {data}")
    return token


# ==========================================================
# SUBSCRIBERS (BASE) — Subscription Search API.
# `q` is effectively REQUIRED and must use a double-equals comparison,
# e.g. "company==01001566" — a bare or colon-separated filter gets a
# misleading "query string must contain equals" 400.
# ==========================================================
async def fetch_all_subscribers(token):
    if not COMPANY_QUERY:
        raise RuntimeError(
            "COMPANY_QUERY is not set. The Subscription Search API rejects calls without a "
            "`q` filter. Set TELENOR_COMPANY_QUERY — try '01001566' first, then '01001155'."
        )

    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    cursor = None
    rows = []
    use_additional_fields = True

    async with aiohttp.ClientSession() as session:
        while True:
            qs = [
                f"limit={PAGE_LIMIT}",
                f"q=company=={quote(str(COMPANY_QUERY), safe='')}",
            ]
            if use_additional_fields:
                qs += [
                    "additionalFields=MONTHLY_DATA",
                    "additionalFields=DATES",
                    "additionalFields=LABEL",
                    "additionalFields=PACKAGE",
                ]
            if cursor:
                qs.append(f"cursor={quote(str(cursor), safe='')}")
            request_url = URL(f"{AERIS['subscriptions_url']}?{'&'.join(qs)}", encoded=True)

            async with session.get(request_url, headers=headers, timeout=ClientTimeout(total=60)) as r:
                if r.status != 200:
                    text = await r.text()
                    if use_additional_fields:
                        print(f"⚠️ additionalFields rejected ({r.status}: {text[:200]}) — "
                              f"retrying without them.")
                        use_additional_fields = False
                        continue
                    raise RuntimeError(f"Subscription Search API failed: {r.status} — {text[:500]}")
                data = await r.json()

            page = data.get("subscriptions") or []
            rows.extend(page)
            cursor = data.get("next")
            if not cursor or not page:
                break

    print(f"✅ Total Telenor SIMs fetched: {len(rows)}")
    if not rows:
        return pd.DataFrame(columns=["ICCID", "IMSI", "MSISDN", "SIM_Status",
                                      "MonthlyData_Bytes", "Enterprise", "Label"])

    df = pd.DataFrame(rows)
    out = pd.DataFrame()
    out["ICCID"] = df.get("iccid", pd.Series(dtype=str)).astype(str).str.strip()
    out["IMSI"] = df.get("imsi", pd.Series(dtype=str)).astype(str).str.strip()
    out["MSISDN"] = df.get("msisdn")
    out["SIM_Status"] = df.get("state")
    out["MonthlyData_Bytes"] = df.get("monthlyData")
    out["Enterprise"] = df.get("enterprise")
    out["Label"] = df.get("label")
    return out.drop_duplicates(subset=["ICCID"], keep="first")


# ==========================================================
# USAGE — Business Analytics Report API, report-file pattern, summed over
# the same 31-day trailing window (T31 -> T1) the 1NCE script uses so the
# comparison against Zenduit_Data_Plan is apples-to-apples.
# ==========================================================
# Confirmed 23 Dec 2026 from a live file. Each usage "file" is a ZIP holding
# three CSVs: <customer>GPRS<yyyymmdd>.csv, ...SMS..., ...TAP.... Only the GPRS
# one is data usage. It starts with a banner, then a ';'-separated header:
#   REC_OPEN_TS ; CHG_ID ; REC_SEQ_NUM ; IMSI ; MSISDN ; ... ;
#   UPLOADED_DATA(B) ; DOWNLOADED_DATA(B)
# There is no ICCID column, so usage is keyed on IMSI, and the volume is
# upload + download in bytes.
# The file dated D holds the traffic for RUN_DATE D-1, so usage for day X is
# read from the file dated X+1.
_USAGE_UNIT_BYTES = {"B": 1, "KB": 1024, "MB": 1024 ** 2, "GB": 1024 ** 3}


def _gprs_text_to_usage(text, source):
    """Parse one GPRS traffic CSV into a DataFrame [IMSI, Bytes] (one row per
    IMSI). Raises if the layout is not the one described above, so a format
    change stops the run instead of silently reporting 0 MB."""
    head = text[:20000].splitlines()[:60]
    header_idx = next(
        (i for i, line in enumerate(head) if ";" in line and "IMSI" in line.upper()), None
    )
    if header_idx is None:
        raise RuntimeError(
            f"Telenor usage file {source}: no ';'-separated header row containing IMSI "
            f"in the first lines. First lines seen: {head[:6]}"
        )

    df = pd.read_csv(
        io.StringIO(text), sep=";", skiprows=header_idx, dtype=str,
        keep_default_na=False, skipinitialspace=True, on_bad_lines="warn",
    )
    df.columns = [str(c).strip() for c in df.columns]

    def _col(prefix):
        return next((c for c in df.columns if c.upper().startswith(prefix)), None)

    imsi_col, up_col, down_col = _col("IMSI"), _col("UPLOADED_DATA"), _col("DOWNLOADED_DATA")
    if not (imsi_col and up_col and down_col):
        raise RuntimeError(
            f"Telenor usage file {source}: expected IMSI / UPLOADED_DATA / DOWNLOADED_DATA "
            f"columns, found {list(df.columns)}"
        )

    total_bytes = 0
    for col in (up_col, down_col):
        unit = col[col.find("(") + 1:col.find(")")].strip().upper() if "(" in col else "B"
        if unit not in _USAGE_UNIT_BYTES:
            raise RuntimeError(f"Telenor usage file {source}: unknown unit in column {col!r}")
        total_bytes = total_bytes + pd.to_numeric(df[col], errors="coerce").fillna(0) * _USAGE_UNIT_BYTES[unit]

    out = pd.DataFrame({"IMSI": df[imsi_col].astype(str).str.strip(), "Bytes": total_bytes})
    out = out[out["IMSI"].str.fullmatch(r"\d+")]
    return out.groupby("IMSI", as_index=False)["Bytes"].sum()


def _usage_from_file(raw, file_id):
    """ZIP -> the GPRS CSV(s) inside -> DataFrame [IMSI, Bytes]."""
    if raw[:4] != b"PK\x03\x04":
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return _gprs_text_to_usage(raw.decode("utf-8-sig", errors="replace"), file_id)

    parts = []
    with zipfile.ZipFile(io.BytesIO(raw)) as zf:
        names = [n for n in zf.namelist() if not n.endswith("/")]
        gprs_names = [n for n in names if "GPRS" in n.upper()]
        if not gprs_names:
            raise RuntimeError(f"Telenor usage file {file_id}: no GPRS CSV in the ZIP, found {names}")
        for name in gprs_names:
            data = zf.read(name)
            if data[:2] == b"\x1f\x8b":
                data = gzip.decompress(data)
            parts.append(_gprs_text_to_usage(data.decode("utf-8-sig", errors="replace"), name))
    return pd.concat(parts, ignore_index=True)


def _usage_window_candidates(day):
    """Confirmed by probing: the API wants midnight-aligned timestamps with
    no milliseconds. The confirmed winner is listed first; the rest are
    fallbacks kept in case the accepted shape ever changes."""
    nxt = day + timedelta(days=1)
    return [
        ("midnight -> next midnight (no ms)  [CONFIRMED WORKING]",
         day.strftime("%Y-%m-%dT00:00:00Z"), nxt.strftime("%Y-%m-%dT00:00:00Z")),
        ("midnight -> next midnight (ms)",
         day.strftime("%Y-%m-%dT00:00:00.000Z"), nxt.strftime("%Y-%m-%dT00:00:00.000Z")),
        ("plain dates, day -> next day",
         day.strftime("%Y-%m-%d"), nxt.strftime("%Y-%m-%d")),
        ("plain dates, same day",
         day.strftime("%Y-%m-%d"), day.strftime("%Y-%m-%d")),
        ("midnight -> end of day (no ms)",
         day.strftime("%Y-%m-%dT00:00:00Z"), day.strftime("%Y-%m-%dT23:59:59Z")),
    ]


_RETRYABLE_STATUS = {429, 500, 502, 503, 504}


async def _get_with_retry(session, url, headers, timeout_seconds, as_bytes=False):
    """GET that waits and retries on rate limiting (429), server errors and
    network errors. Returns (status, body). Seen live on 23 Dec 2026: the
    usage API answers "429 API rate limit exceeded" during the 31-day loop,
    which silently dropped 7 of 31 days before this retry existed."""
    status, body = None, b"" if as_bytes else ""
    for attempt in range(1, USAGE_HTTP_RETRIES + 1):
        try:
            async with session.get(url, headers=headers, timeout=ClientTimeout(total=timeout_seconds)) as r:
                status = r.status
                body = await r.read() if as_bytes else await r.text()
                retry_after = r.headers.get("Retry-After")
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            status, body, retry_after = "error", (b"" if as_bytes else str(e)), None
        if status not in _RETRYABLE_STATUS and status != "error":
            return status, body
        if attempt < USAGE_HTTP_RETRIES:
            wait = min(60, int(retry_after)) if retry_after and retry_after.isdigit() else min(60, 2 ** attempt)
            await asyncio.sleep(wait)
    return status, body


async def _list_usage_files_for_day(session, headers, day, window_cache):
    """Tries the confirmed window format first once known; otherwise probes
    every candidate in order and remembers whichever one the API accepts,
    so a 31-day loop doesn't re-probe on every single day."""
    candidates = _usage_window_candidates(day)
    indices = [window_cache["index"]] if window_cache["index"] is not None else range(len(candidates))

    for idx in indices:
        label, f_val, t_val = candidates[idx]
        qs = [f"fromDate={quote(f_val, safe='')}", f"toDate={quote(t_val, safe='')}"]
        probe_url = URL(f"{AERIS['analytics_base']}/usages?{'&'.join(qs)}", encoded=True)

        status, body = await _get_with_retry(session, probe_url, headers, 60)
        if status != 200:
            print(f"  usage window '{label}' rejected for {day} ({status}): {body[:160]}")
            continue
        try:
            candidate = json.loads(body)
        except json.JSONDecodeError:
            continue

        window_cache["index"] = idx
        return candidate.get("usages") or []

    return []


async def _download_usage_file(session, token, file_id, accept_cache):
    accepts = [accept_cache["accept"]] if accept_cache["accept"] else \
        ["*/*", "text/csv", "application/octet-stream", "application/gzip"]
    for accept in accepts:
        headers = {"Authorization": f"Bearer {token}", "Accept": accept}
        status, raw = await _get_with_retry(
            session, f"{AERIS['analytics_base']}/usages/{file_id}", headers, 180, as_bytes=True
        )
        if status == 200:
            accept_cache["accept"] = accept
            return raw
        print(f"  download of usage file {file_id} failed ({status}) with Accept {accept!r}")
    return None


async def _fetch_day_usage(session, headers, token, usage_day, window_cache, accept_cache):
    """Usage for one day as DataFrame [IMSI, Bytes], or None if that day's
    file is not available. Traffic for usage_day is in the file dated the
    next day; a one-day listing can also return the neighbouring file, so
    only the file stamped with the wanted date is used (no double counting)."""
    file_day = usage_day + timedelta(days=1)
    files = await _list_usage_files_for_day(session, headers, file_day, window_cache)
    wanted = file_day.strftime("%Y-%m-%d")
    on_target = [f for f in files if str(f.get("date", "")).startswith(wanted) and f.get("id")]
    if not on_target:
        return None

    parts = []
    for f in on_target:
        raw = await _download_usage_file(session, token, f["id"], accept_cache)
        if raw is None:
            print(f"⚠️ usage file {f['id']} for {usage_day} could not be downloaded.")
            return None
        # Parsing ~130k lines is CPU work; keep the event loop free.
        parts.append(await asyncio.to_thread(_usage_from_file, raw, f["id"]))
    return pd.concat(parts, ignore_index=True)


async def fetch_usage_range(token, start_date, end_date, concurrency=USAGE_CONCURRENCY):
    """Returns (DataFrame [IMSI, ICCID, Telenor_MB_Usage], days_loaded, days_total).
    Raises if no usage could be read at all — the report must not go out
    showing 0 MB for every SIM."""
    days = [start_date + timedelta(days=i) for i in range((end_date - start_date).days + 1)]
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    window_cache = {"index": None}
    accept_cache = {"accept": None}
    results = {}

    async with aiohttp.ClientSession() as session:
        # Prime the window/accept-header caches sequentially on day one so
        # the concurrent batch below doesn't race on discovering them.
        results[days[0]] = await _fetch_day_usage(session, headers, token, days[0], window_cache, accept_cache)

        sem = asyncio.Semaphore(concurrency)

        async def _bounded(day):
            async with sem:
                return day, await _fetch_day_usage(session, headers, token, day, window_cache, accept_cache)

        tasks = [_bounded(d) for d in days[1:]]
        for coro in tqdm_asyncio.as_completed(tasks, total=len(tasks), desc="Fetching Telenor usage files"):
            day, part = await coro
            results[day] = part

    missing = sorted(d for d, part in results.items() if part is None)
    loaded = [part for part in results.values() if part is not None]
    if missing:
        print(f"⚠️ No Telenor usage file for {len(missing)} of {len(days)} days: "
              f"{[d.isoformat() for d in missing]} — usage for those days is not in the totals.")
    if not loaded:
        raise RuntimeError("No Telenor usage could be read for any day in the window — report not sent")

    usage = pd.concat(loaded, ignore_index=True).groupby("IMSI", as_index=False)["Bytes"].sum()
    usage["Telenor_MB_Usage"] = (usage["Bytes"] / (1024 * 1024)).round(2)
    usage["ICCID"] = None
    print(f"✅ Telenor usage read for {len(days) - len(missing)} of {len(days)} days | "
          f"{len(usage)} IMSIs with records | total {usage['Telenor_MB_Usage'].sum():,.0f} MB")
    return usage[["IMSI", "ICCID", "Telenor_MB_Usage"]], len(days) - len(missing), len(days)


# ==========================================================
# ZOHO ANALYTICS — the only source of Zenduit-side data for this report
# (ICCID -> AccountId/Device_Serial/Zenduit_Data_Plan/CompanyName/usage,
# plus AccountId -> customer name).
# ==========================================================
def get_zoho_analytics_token():
    _report_zoho_credential_sources()
    r = requests.post(
        f"https://{ZOHO_ACCOUNTS_DOMAIN}/oauth/v2/token",
        data={
            "refresh_token": ZOHO_ANALYTICS_REFRESH_TOKEN,
            "client_id": ZOHO_ANALYTICS_CLIENT_ID,
            "client_secret": ZOHO_ANALYTICS_CLIENT_SECRET,
            "grant_type": "refresh_token",
        },
        timeout=30,
    )
    data = r.json()
    if r.status_code != 200 or "access_token" not in data:
        raise RuntimeError(f"Zoho Analytics OAuth failed | status={r.status_code} | response={data}")

    granted = data.get("scope")
    print(f"Zoho token acquired. Granted scope: {granted or '(not reported by Zoho)'}")
    if granted and "ZohoAnalytics" not in granted:
        print("⚠️ The granted scope contains no ZohoAnalytics.* entries — exports below will "
              "fail with INVALID_OAUTHSCOPE. The refresh token needs Analytics scopes.")
    return data["access_token"]


def _zoho_headers(token):
    return {"Authorization": f"Zoho-oauthtoken {token}", "ZANALYTICS-ORGID": str(ZOHO_ORG_ID)}


def _zoho_create_job(token, view_id):
    url = f"{ZOHO_ANALYTICS_API}/bulk/workspaces/{ZOHO_ANALYTICS_WORKSPACE_ID}/views/{view_id}/data"
    params = {"CONFIG": json.dumps({"responseFormat": "csv"}, separators=(",", ":"))}
    resp = requests.get(url, params=params, headers=_zoho_headers(token), timeout=60)
    if resp.status_code >= 400:
        raise RuntimeError(f"Zoho Analytics create-export-job (view {view_id}) failed: "
                            f"{resp.status_code}: {resp.text[:500]}")
    job_id = (resp.json().get("data") or {}).get("jobId")
    if not job_id:
        raise RuntimeError(f"Zoho Analytics: no jobId returned for view {view_id}: {resp.text[:300]}")
    return job_id


def _zoho_wait(token, job_id, timeout_seconds=ZOHO_ANALYTICS_EXPORT_TIMEOUT_SECONDS):
    url = f"{ZOHO_ANALYTICS_API}/bulk/workspaces/{ZOHO_ANALYTICS_WORKSPACE_ID}/exportjobs/{job_id}"
    start = time.time()
    deadline = start + timeout_seconds
    last_log = start
    while time.time() < deadline:
        resp = requests.get(url, params={"responseFormat": "json"}, headers=_zoho_headers(token), timeout=60)
        resp.raise_for_status()
        info = resp.json().get("data") or {}
        if info.get("jobStatus") == "JOB COMPLETED" or str(info.get("jobCode")) == "1004":
            return info["downloadUrl"]
        if str(info.get("jobCode")) in ("1003", "1005"):
            raise RuntimeError(f"Zoho Analytics export job {job_id} failed: {info}")
        now = time.time()
        if now - last_log >= 30:
            print(f"  ...still waiting on Zoho Analytics export job {job_id} "
                  f"({now - start:.0f}s elapsed, timeout at {timeout_seconds}s)")
            last_log = now
        time.sleep(2)
    raise RuntimeError(f"Zoho Analytics export job {job_id} timed out after {timeout_seconds}s.")


def _zoho_download(token, url):
    resp = requests.get(url, headers={**_zoho_headers(token), "Accept-Encoding": "identity"}, timeout=180)
    resp.raise_for_status()
    text = resp.text
    return text[1:] if text and text[0] == "﻿" else text


def _flatten(obj, parent="", out=None):
    out = {} if out is None else out
    for k, v in obj.items():
        key = f"{parent}_{k}" if parent else k
        if isinstance(v, dict):
            _flatten(v, key, out)
        else:
            out[key] = v
    return out


def _parse_zoho_export(text):
    if text.lstrip()[:1] in ("{", "["):
        obj = json.loads(text)
        recs = obj.get("data") if isinstance(obj, dict) and "data" in obj else obj
        if isinstance(recs, dict):
            recs = [recs]
        return [_flatten(r) for r in recs if isinstance(r, dict)]
    return list(csv.DictReader(text.splitlines()))


def fetch_analytics_view(token, view_id, label, retries=2, timeout_seconds=ZOHO_ANALYTICS_EXPORT_TIMEOUT_SECONDS):
    """Runs a Zoho Analytics bulk export job and returns parsed rows (empty
    list on failure). Retries the whole job so a flaky export can't take
    down the run — the caller falls back to an empty lookup instead."""
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            job_id = _zoho_create_job(token, view_id)
            print(f"  Zoho Analytics export job created for '{label}': {job_id} (attempt {attempt}/{retries})")
            download_url = _zoho_wait(token, job_id, timeout_seconds=timeout_seconds)
            rows = _parse_zoho_export(_zoho_download(token, download_url))
            print(f"--- {label}: {len(rows)} rows. Columns found: "
                  f"{list(rows[0].keys()) if rows else '(no rows returned)'} ---")
            return rows
        except Exception as e:
            last_err = e
            print(f"⚠️ Zoho Analytics export for '{label}' failed on attempt {attempt}/{retries}: {e}")
    print(f"⚠️ Zoho Analytics export for '{label}' failed after {retries} attempt(s) — giving up. "
          f"Last error: {last_err}")
    return []


_ZENDUIT_DEVICE_COLUMNS = ["ICCID_KEY", "Zenduit_SIM", "AccountId", "Device_Serial", "Zenduit_Data_Plan",
                           "CompanyName", "Zenduit_Usage_MB", "Zenduit_BillingStatus"]


def fetch_zenduit_devices_analytics(token):
    rows = fetch_analytics_view(token, ZOHO_ANALYTICS_ZENDUIT_DEVICES_VIEW_ID, "Zenduit Devices (analytics)")
    if not rows:
        print("⚠️ Zenduit Devices (analytics) export returned no data — "
              "device/account info will be empty for every SIM this run.")
        return pd.DataFrame(columns=_ZENDUIT_DEVICE_COLUMNS)

    df = pd.DataFrame(rows)
    col_map = {
        "ICCID": _find_col(df, ["ICCID", "SIM", "Sim", "SIM Number", "Iccid"]),
        "AccountId": _find_col(df, ["AccountId", "Account_Id", "AccountID", "Account Id",
                                     "CustomerId", "Customer_Id"]),
        "Device_Serial": _find_col(df, ["Device_Serial", "DeviceSerial", "Serial", "Device Serial"]),
        "Zenduit_Data_Plan": _find_col(df, ["Zenduit_Data_Plan", "DataPlan", "Data Plan",
                                             "Data_Plan", "Plan"]),
        "CompanyName": _find_col(df, ["CompanyName", "Company_Name", "Company Name", "Company"]),
        "Zenduit_Usage_MB": _find_col(df, ["Zenduit_Usage_MB", "Data_Usage", "Usage",
                                            "Zenduit_Usage", "Usage_MB", "Data Usage", "DataUsage"]),
        "Zenduit_BillingStatus": _find_col(df, ["Zenduit_BillingStatus", "BillingStatus",
                                                 "Billing_Status", "Billing Status", "Status"]),
    }
    print(f"Column match — Zenduit Devices (analytics): {col_map}")

    if not col_map["ICCID"]:
        print("⚠️ Couldn't find an ICCID/SIM column in the Zenduit Devices view — returning an empty lookup.")
        return pd.DataFrame(columns=_ZENDUIT_DEVICE_COLUMNS)

    missing = [k for k, v in col_map.items() if v is None and k != "ICCID"]
    if missing:
        print(f"⚠️ These fields weren't found and will be blank/0 for every SIM: {missing}.")

    out = pd.DataFrame()
    out["ICCID"] = df[col_map["ICCID"]].astype(str).str.strip()
    out["AccountId"] = df[col_map["AccountId"]].astype(str).str.strip() if col_map["AccountId"] else None
    out["Device_Serial"] = df[col_map["Device_Serial"]].astype(str).str.strip() if col_map["Device_Serial"] else None
    out["Zenduit_Data_Plan"] = (
        pd.to_numeric(df[col_map["Zenduit_Data_Plan"]], errors="coerce").fillna(0)
        if col_map["Zenduit_Data_Plan"] else 0
    )
    out["CompanyName"] = df[col_map["CompanyName"]] if col_map["CompanyName"] else None
    out["Zenduit_Usage_MB"] = (
        pd.to_numeric(df[col_map["Zenduit_Usage_MB"]], errors="coerce").fillna(0)
        if col_map["Zenduit_Usage_MB"] else 0
    )
    out["Zenduit_BillingStatus"] = df[col_map["Zenduit_BillingStatus"]] if col_map["Zenduit_BillingStatus"] else None

    # Match on the 19-digit key, and where one SIM sits on several device
    # rows prefer an Active device, then the highest data plan.
    out["ICCID_KEY"] = out["ICCID"].map(_iccid_key)
    out = out[out["ICCID_KEY"].notna()].rename(columns={"ICCID": "Zenduit_SIM"})
    total_rows, unique_sims = len(out), out["ICCID_KEY"].nunique()
    if total_rows != unique_sims:
        print(f"ℹ️ Zenduit Devices (analytics) has {total_rows} rows for only {unique_sims} unique "
              f"SIMs — keeping an Active device first, then the highest Zenduit_Data_Plan.")
    out["_active"] = out["Zenduit_BillingStatus"].astype(str).str.strip().str.lower().eq("active")
    out = (out.sort_values(["_active", "Zenduit_Data_Plan"], ascending=False)
              .drop_duplicates(subset=["ICCID_KEY"], keep="first")
              .drop(columns=["_active"]))
    return out[_ZENDUIT_DEVICE_COLUMNS]


def fetch_account_name_lookup(token):
    rows = fetch_analytics_view(token, ZOHO_ANALYTICS_ACCOUNTS_VIEW_ID, "Accounts (analytics)")
    if not rows:
        print("⚠️ Accounts (analytics) export returned no data — Analytics_Customer_Name will be empty.")
        return pd.DataFrame(columns=["AccountId", "Analytics_Customer_Name"])

    df_accounts = pd.DataFrame(rows)
    account_id_col = _find_col(df_accounts, ["Id", "AccountId", "Account_Id", "AccountID"])
    account_name_col = _find_col(df_accounts, ["Account Name", "AccountName", "Account_Name", "Name",
                                                "CustomerName", "Customer_Name"])
    print(f"Column match — accounts id: {account_id_col!r} | accounts name: {account_name_col!r}")
    if not (account_id_col and account_name_col):
        print("⚠️ Couldn't confidently identify the id/name columns in the Accounts view — "
              "returning an empty lookup.")
        return pd.DataFrame(columns=["AccountId", "Analytics_Customer_Name"])

    df_lookup = df_accounts[[account_id_col, account_name_col]].rename(
        columns={account_id_col: "AccountId", account_name_col: "Analytics_Customer_Name"}
    )
    df_lookup["AccountId"] = df_lookup["AccountId"].astype(str).str.strip()
    return df_lookup.drop_duplicates(subset=["AccountId"], keep="first")


# ==========================================================
# GMAIL OAUTH2 — mint a short-lived access token from the client
# id/secret/refresh token, then call the Gmail REST API directly.
# ==========================================================
def get_gmail_access_token():
    """Exchange the long-lived refresh token for a short-lived Gmail access token."""
    r = requests.post(
        GMAIL_TOKEN_URL,
        data={
            "client_id": GMAIL_CLIENT_ID,
            "client_secret": GMAIL_CLIENT_SECRET,
            "refresh_token": GMAIL_REFRESH_TOKEN,
            "grant_type": "refresh_token",
        },
        timeout=30,
    )
    data = r.json()
    if r.status_code != 200 or "access_token" not in data:
        raise RuntimeError(
            f"Gmail OAuth failed | status={r.status_code} | response={data}"
        )
    return data["access_token"]


# ==========================================================
# EMAIL — same shape as the 1NCE/FloLive/Monogoto scripts' send_email():
# build the MIME message, then POST it to the Gmail API.
# ==========================================================
def send_email(overconsumption_count, unmapped_count, excel_buffer, usage_days_loaded=None, usage_days_total=None):
    msg = EmailMessage()
    msg["Subject"] = "Monthly Telenor SIM Usage Audit – Overconsumption Report"
    msg["From"] = EMAIL_SENDER
    msg["To"] = ", ".join(EMAIL_TO)
    msg.set_content(f"""
Hello Team,

Please find the monthly Telenor SIM usage audit report attached.

Summary:
- Overconsumption SIMs: {overconsumption_count}
- ICCIDs without active customer in Zenduit Devices (analytics): {unmapped_count}
- Days of Telenor usage included: {usage_days_loaded} of {usage_days_total}

Regards,
Nandhiv
""")
    msg.add_attachment(
        excel_buffer.read(),
        maintype="application",
        subtype="vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        filename="telenor_overconsumption_report.xlsx",
    )

    raw = base64.urlsafe_b64encode(msg.as_bytes()).decode("ascii")
    access_token = get_gmail_access_token()
    r = requests.post(
        "https://gmail.googleapis.com/gmail/v1/users/me/messages/send",
        headers={"Authorization": f"Bearer {access_token}", "Content-Type": "application/json"},
        json={"raw": raw},
        timeout=120,
    )
    if r.status_code != 200:
        raise RuntimeError(f"Gmail send failed | status={r.status_code} | response={r.text}")
    print(f"📧 Email sent via Gmail API (message id: {r.json().get('id')})")


# ==========================================================
# MAIN
# ==========================================================
async def main():
    print("🔹 Getting Telenor (Aeris/IoT Accelerator) token...")
    token = await get_aeris_token()

    print("🔹 Fetching all Telenor subscribers...")
    df_base = await fetch_all_subscribers(token)

    today = datetime.now(timezone.utc).date()
    start_dt = today - timedelta(days=31)
    end_dt = today - timedelta(days=1)

    def zoho_analytics_chain():
        try:
            za_token = get_zoho_analytics_token()
            d_devices = fetch_zenduit_devices_analytics(za_token)
            d_account_name_lookup = fetch_account_name_lookup(za_token)
        except Exception as e:
            print(f"⚠️ Zoho Analytics lookups unavailable this run: {e}")
            d_devices = pd.DataFrame(columns=_ZENDUIT_DEVICE_COLUMNS)
            d_account_name_lookup = pd.DataFrame(columns=["AccountId", "Analytics_Customer_Name"])
        return d_devices, d_account_name_lookup

    print(f"🔹 Fetching Telenor usage ({start_dt} to {end_dt}) and Zoho Analytics data concurrently...")
    (df_usage, usage_days_loaded, usage_days_total), (df_z_devices, df_account_name_lookup) = await asyncio.gather(
        fetch_usage_range(token, start_dt, end_dt),
        asyncio.to_thread(zoho_analytics_chain),
    )
    print(f"✅ Zenduit devices (analytics) fetched: {len(df_z_devices)}")

    # The usage file has IMSI only, so usage joins to the SIM list on IMSI.
    df_base = df_base.merge(df_usage[["IMSI", "Telenor_MB_Usage"]], on="IMSI", how="left")
    sims_with_usage = int(df_base["Telenor_MB_Usage"].notna().sum())
    print(f"✅ Usage matched to {sims_with_usage} of {len(df_base)} SIMs by IMSI")
    if sims_with_usage == 0:
        raise RuntimeError(
            "Telenor usage was read but matched no SIM by IMSI — report not sent. "
            f"Sample SIM IMSIs: {df_base['IMSI'].head(3).tolist()} | "
            f"sample usage IMSIs: {df_usage['IMSI'].head(3).tolist()}"
        )

    # Step 1: Telenor (ICCID) <-> Zoho Analytics "Zenduit Devices" view.
    # Matched on the first 19 digits of the ICCID (see _iccid_key).
    df_base["ICCID_KEY"] = df_base["ICCID"].map(_iccid_key)
    df_base = df_base.merge(df_z_devices, on="ICCID_KEY", how="left")
    print(f"✅ SIMs matched to a Zenduit device: {int(df_base['Zenduit_SIM'].notna().sum())} of {len(df_base)}")
    df_base["Zenduit_Usage_MB"] = _numeric_fillna(df_base["Zenduit_Usage_MB"])

    # Step 2: AccountId -> Account Name via the Zoho Analytics Accounts table.
    df_base = df_base.merge(df_account_name_lookup, on="AccountId", how="left")
    print(f"✅ Account Name lookup merged: "
          f"{df_base['Analytics_Customer_Name'].notna().sum()} / {len(df_base)} SIMs matched")

    df_base["Telenor_MB_Usage"] = _numeric_fillna(df_base["Telenor_MB_Usage"])
    df_base["Zenduit_Data_Plan"] = _numeric_fillna(df_base["Zenduit_Data_Plan"])

    df_base["Consumption"] = ""
    df_base.loc[
        df_base["Telenor_MB_Usage"] > df_base["Zenduit_Data_Plan"],
        "Consumption"
    ] = "Overconsumption"

    device_keys = set(df_z_devices["ICCID_KEY"].dropna())
    df_no_customer_in_zenduone = df_base[
        df_base["ICCID"].notna() & ~df_base["ICCID_KEY"].isin(device_keys)
    ].drop(columns=["ICCID_KEY"])
    df_base = df_base.drop(columns=["ICCID_KEY"])

    df_account_summary = (
        df_base[df_base["AccountId"].notna()]
        .groupby(["AccountId", "Analytics_Customer_Name"], dropna=False)
        .agg(
            iccid_count=("ICCID", "nunique"),
            telenor_usage_mb=("Telenor_MB_Usage", "sum"),
            zenduit_usage_mb=("Zenduit_Usage_MB", "sum"),
        )
        .reset_index()
    )

    print("🔹 Writing Excel file...")
    excel_buffer = BytesIO()
    with pd.ExcelWriter(excel_buffer, engine="xlsxwriter") as writer:
        df_base.to_excel(writer, sheet_name="base_combined", index=False)
        df_no_customer_in_zenduone.to_excel(writer, sheet_name="no_customer_in_zenduone", index=False)
        df_account_summary.to_excel(writer, sheet_name="account_usage_summary", index=False)
    excel_buffer.seek(0)
    print("✅ DONE → Excel generated")

    overconsumption_count = df_base[df_base["Consumption"] == "Overconsumption"].shape[0]
    unmapped_iccid_count = df_no_customer_in_zenduone.shape[0]
    print(f"📊 Overconsumption count: {overconsumption_count}")
    print(f"📊 ICCIDs without active customer: {unmapped_iccid_count}")

    print("🔹 Sending email...")
    send_email(
        overconsumption_count=overconsumption_count,
        unmapped_count=unmapped_iccid_count,
        excel_buffer=excel_buffer,
        usage_days_loaded=usage_days_loaded,
        usage_days_total=usage_days_total,
    )


if __name__ == "__main__":
    asyncio.run(main())
