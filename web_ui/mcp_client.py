"""Client and lead-extraction pipeline on top of the LinkedIn MCP server."""

from __future__ import annotations

import asyncio
import json
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx2 as httpx

DEFAULT_MCP_URL = os.environ.get("LINKEDIN_MCP_URL", "http://127.0.0.1:8765/mcp")

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
POST_DATE_RE = re.compile(
    r"\b(\d+\s*(?:m|h|d|w|mo|yr|min|hour|hours|day|days|week|weeks|month|months))\s*•",
    re.IGNORECASE,
)

COUNTRY_ISO_MAP = {
    "uk": "GB",
    "united kingdom": "GB",
    "gb": "GB",
    "england": "GB",
    "usa": "US",
    "us": "US",
    "united states": "US",
    "italy": "IT",
    "itly": "IT",
    "italia": "IT",
    "germany": "DE",
    "france": "FR",
    "netherlands": "NL",
    "switzerland": "CH",
    "belgium": "BE",
    "austria": "AT",
    "canada": "CA",
    "australia": "AU",
    "spain": "ES",
    "sweden": "SE",
    "denmark": "DK",
    "singapore": "SG",
}

FUNDING_KEYWORDS = (
    "fully funded",
    "funded",
    "stipend",
    "scholarship",
    "studentship",
    "gra",
    "assistantship",
    "fellowship",
    "epsrc",
    "msca",
    "marie curie",
    "nih",
    "horizon europe",
    "tuition",
    "salary",
)

PHD_KEYWORDS = (
    "phd",
    "ph.d",
    "doctoral",
    "doctorate",
    "dottorato",
    "studentship",
    "graduate research assistant",
    "gra ",
)


def _parse_mcp_sse(raw_text: str) -> dict[str, Any]:
    """Extract the last JSON-RPC payload from an SSE or plain-JSON MCP response."""
    stripped = raw_text.strip()
    if stripped.startswith("{"):
        return json.loads(stripped)
    last_data: dict[str, Any] = {}
    for line in raw_text.splitlines():
        if line.startswith("data: "):
            try:
                last_data = json.loads(line[6:])
            except json.JSONDecodeError:
                continue
    return last_data


def _extract_structured(resp_json: dict[str, Any]) -> dict[str, Any]:
    result = resp_json.get("result", {})
    if isinstance(result.get("structuredContent"), dict):
        return result["structuredContent"]
    content = result.get("content", [])
    if content and isinstance(content[0], dict):
        txt = content[0].get("text", "")
        if txt.startswith("{"):
            try:
                return json.loads(txt)
            except json.JSONDecodeError:
                pass
    return result


class LinkedInMCPClient:
    """Lightweight async HTTP client for a running LinkedIn MCP server."""

    def __init__(self, mcp_url: str = DEFAULT_MCP_URL) -> None:
        self.mcp_url = mcp_url
        self._session_id: str | None = None
        self._req_id = 0

    async def initialize(self, client: httpx.AsyncClient) -> None:
        self._req_id += 1
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        payload = {
            "jsonrpc": "2.0",
            "id": self._req_id,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "academic-lead-ui", "version": "1.0"},
            },
        }
        resp = await client.post(self.mcp_url, json=payload, headers=headers, timeout=20.0)
        resp.raise_for_status()
        sid = resp.headers.get("mcp-session-id")
        if sid:
            self._session_id = sid
            notif = {"jsonrpc": "2.0", "method": "notifications/initialized"}
            await client.post(
                self.mcp_url,
                json=notif,
                headers={**headers, "Mcp-Session-Id": sid},
                timeout=10.0,
            )

    async def call_tool(
        self, client: httpx.AsyncClient, name: str, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        if not self._session_id:
            await self.initialize(client)
        self._req_id += 1
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if self._session_id:
            headers["Mcp-Session-Id"] = self._session_id
        payload = {
            "jsonrpc": "2.0",
            "id": self._req_id,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }
        resp = await client.post(
            self.mcp_url, json=payload, headers=headers, timeout=180.0
        )
        if resp.status_code == 400 or resp.status_code == 404:
            # Session may have expired; re-initialize once
            self._session_id = None
            await self.initialize(client)
            if self._session_id:
                headers["Mcp-Session-Id"] = self._session_id
            resp = await client.post(
                self.mcp_url, json=payload, headers=headers, timeout=180.0
            )
        resp.raise_for_status()
        parsed = _parse_mcp_sse(resp.text)
        return _extract_structured(parsed)


def _map_linkedin_date_posted(time_range: str) -> str | None:
    return {
        "24h": "past-24h",
        "7d": "past-week",
        "30d": "past-month",
    }.get(time_range)


def _date_cutoff_iso(time_range: str) -> str | None:
    days_map = {
        "24h": 1,
        "7d": 7,
        "30d": 30,
        "90d": 90,
        "365d": 365,
    }
    days = days_map.get(time_range)
    if days is None:
        return None
    dt = datetime.now(timezone.utc) - timedelta(days=days)
    return dt.strftime("%Y-%m-%d")


def _draft_email(lead: dict[str, Any]) -> tuple[str, str]:
    prof = lead["professor_name"]
    focus = lead["research_focus"]
    uni = lead["university_lab"]
    title = lead["post_title"]
    date_str = lead["post_date"]
    subject = f"Prospective PhD Inquiry: {focus[:55]} ({uni.split('—')[0].strip()})"
    body = (
        f"Dear {prof},\n\n"
        f"I came across your recent announcement/work titled \"{title}\" ({date_str}) at {uni}.\n\n"
        f"My background centers on AI agents, multi-agent architectures, machine learning, and scalable data systems, "
        f"and I am eager to apply these methods to {focus}.\n\n"
        f"I would welcome the opportunity to share my CV and briefly discuss your funded PhD/research opening and potential alignment.\n\n"
        f"Best regards,\n[Your Name]"
    )
    return subject, body


def _parse_linkedin_posts(
    raw_text: str,
    refs: list[dict[str, Any]],
    field: str,
    country: str,
) -> list[dict[str, Any]]:
    """Parse feed posts returned by LinkedIn MCP search_posts into structured leads."""
    leads: list[dict[str, Any]] = []
    person_refs = {
        (r.get("text") or "").split("•")[0].strip().lower(): r.get("url", "")
        for r in refs
        if r.get("kind") == "person" and r.get("text")
    }
    post_urls = [
        r.get("url", "")
        for r in refs
        if r.get("kind") == "feed_post" and "/posts/" in (r.get("url") or "")
    ]

    blocks = raw_text.split("Feed post\n")
    for idx, block in enumerate(blocks):
        lines = [ln.strip() for ln in block.splitlines() if ln.strip()]
        if len(lines) < 4:
            continue
        low = block.lower()
        has_phd = any(k in low for k in PHD_KEYWORDS)
        has_funding = any(k in low for k in FUNDING_KEYWORDS)
        if not (has_phd and has_funding):
            continue

        author = lines[0].split("•")[0].strip()
        if not author or len(author) > 70:
            continue

        headline = ""
        post_date = "Recent (LinkedIn)"
        for ln in lines[1:6]:
            if ln in ("3rd+", "2nd", "1st", "• 3rd+", "• 2nd", "• 1st", "Follow"):
                continue
            m_date = POST_DATE_RE.search(ln)
            if m_date:
                post_date = f"{m_date.group(1).strip()} (LinkedIn)"
                continue
            if not headline and len(ln) > 10:
                headline = ln

        emails = EMAIL_RE.findall(block)
        official_email = emails[0] if emails else "See LinkedIn Post / Directory"

        # Find a clean title/excerpt from the post body
        body_lines = [
            ln
            for ln in lines[3:]
            if ln not in ("Follow", "… more") and not POST_DATE_RE.search(ln)
        ]
        excerpt = " ".join(body_lines[:3])[:160].strip()
        if len(" ".join(body_lines[:3])) > 160:
            excerpt += "..."

        # Resolve LinkedIn link
        link = ""
        author_key = author.lower()
        for pk, pu in person_refs.items():
            if author_key in pk or pk in author_key:
                link = f"https://www.linkedin.com{pu}"
                break
        if not link and idx < len(post_urls):
            link = f"https://www.linkedin.com{post_urls[idx]}"
        if not link:
            link = f"https://www.linkedin.com/search/results/content/?keywords={field.replace(' ', '%20')}%20{country.replace(' ', '%20')}"

        # Determine funding label
        funding_hits = [k for k in ("fully funded", "epsrc", "msca", "marie curie", "stipend", "scholarship", "studentship", "gra", "funded") if k in low]
        funding_type = ", ".join(h.title() for h in funding_hits[:3]) or "Funded PhD / Research Position"

        lead: dict[str, Any] = {
            "professor_name": author,
            "university_lab": headline[:110] or f"LinkedIn Academic Post ({country})",
            "research_focus": f"{field} ({country})",
            "funding_type": funding_type,
            "post_title": excerpt or f"LinkedIn PhD Opening: {field}",
            "post_date": post_date,
            "official_email": official_email,
            "post_link": link,
            "outreach_status": "Not Contacted",
            "source": "LinkedIn",
        }
        subj, body = _draft_email(lead)
        lead["subject_line"] = subj
        lead["email_body"] = body
        leads.append(lead)
    return leads


async def _search_openalex_leads(
    client: httpx.AsyncClient,
    field: str,
    country: str,
    time_range: str,
) -> list[dict[str, Any]]:
    """Query OpenAlex for recent active PIs publishing in the field & country."""
    iso = COUNTRY_ISO_MAP.get(country.strip().lower())
    filters = ["has_abstract:true"]
    if iso:
        filters.append(f"authorships.institutions.country_code:{iso}")
    cutoff = _date_cutoff_iso(time_range)
    if cutoff:
        filters.append(f"from_publication_date:{cutoff}")

    params = {
        "search": field,
        "filter": ",".join(filters),
        "sort": "publication_date:desc",
        "per-page": "5",
    }
    try:
        resp = await client.get(
            "https://api.openalex.org/works",
            params=params,
            headers={"User-Agent": "AcademicLeadAgent/1.0 (mailto:research@example.org)"},
            timeout=20.0,
        )
        if resp.status_code != 200:
            return []
        data = resp.json()
    except Exception:
        return []

    leads: list[dict[str, Any]] = []
    for work in data.get("results", []):
        authorships = work.get("authorships") or []
        if not authorships:
            continue
        # Senior / corresponding author is typically last or marked corresponding
        senior = next(
            (a for a in reversed(authorships) if a.get("is_corresponding")),
            authorships[-1],
        )
        author_obj = senior.get("author") or {}
        prof_name = author_obj.get("display_name")
        if not prof_name:
            continue
        insts = senior.get("institutions") or []
        uni_name = insts[0].get("display_name") if insts else f"Research Institution ({country})"
        title = work.get("title") or f"Recent Research in {field}"
        pub_date = work.get("publication_date") or "Recent"
        doi_or_id = work.get("doi") or work.get("id") or "https://openalex.org"
        grants = work.get("grants") or []
        funder = ""
        if grants and isinstance(grants[0], dict):
            funder = grants[0].get("funder_display_name") or ""
        funding_type = (
            f"Grant-Supported Lab ({funder})"
            if funder
            else f"Active Funded Research Group ({country})"
        )

        lead: dict[str, Any] = {
            "professor_name": prof_name,
            "university_lab": uni_name,
            "research_focus": f"{field} ({country})",
            "funding_type": funding_type,
            "post_title": title,
            "post_date": f"{pub_date} (Publication)",
            "official_email": "Verify via University Directory",
            "post_link": doi_or_id,
            "outreach_status": "Not Contacted",
            "source": "Web / OpenAlex",
        }
        subj, body = _draft_email(lead)
        lead["subject_line"] = subj
        lead["email_body"] = body
        leads.append(lead)
    return leads


async def run_lead_search(
    fields: list[str],
    countries: list[str],
    time_range: str,
    linkedin_only: bool,
    progress_cb: Any = None,
    mcp_url: str = DEFAULT_MCP_URL,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Run LinkedIn MCP (and optionally Web/OpenAlex) searches across fields & countries."""
    logs: list[str] = []
    all_leads: list[dict[str, Any]] = []
    seen_keys: set[str] = set()

    def log(msg: str) -> None:
        logs.append(msg)
        if progress_cb:
            progress_cb(msg)

    date_posted = _map_linkedin_date_posted(time_range)
    mcp_client = LinkedInMCPClient(mcp_url=mcp_url)

    async with httpx.AsyncClient() as client:
        # 1. LinkedIn MCP search_posts
        try:
            await mcp_client.initialize(client)
            log(f"Connected to LinkedIn MCP server at {mcp_client.mcp_url}")
            mcp_ok = True
        except Exception as exc:
            log(f"LinkedIn MCP connection warning: {exc}")
            mcp_ok = False

        if mcp_ok:
            # Build up to 6 concise queries across fields & countries to stay within rate limits
            pairs: list[tuple[str, str]] = []
            for f in fields:
                for c in countries:
                    pairs.append((f, c))
            for f, c in pairs[:6]:
                kw = f"PhD {f} {c} funded"
                log(f"LinkedIn MCP search_posts: '{kw}' (date_posted={date_posted or 'any'})")
                try:
                    res = await mcp_client.call_tool(
                        client,
                        "search_posts",
                        {
                            "keywords": kw,
                            "max_pages": 2,
                            "sort_by": "date",
                            **({"date_posted": date_posted} if date_posted else {}),
                        },
                    )
                    if res.get("isError"):
                        err_txt = str(res.get("content", ""))
                        log(f"LinkedIn MCP returned notice: {err_txt[:180]}")
                    else:
                        txt = (res.get("sections") or {}).get("search_results", "")
                        refs = (res.get("references") or {}).get("search_results", [])
                        parsed = _parse_linkedin_posts(txt, refs, f, c)
                        log(f"Extracted {len(parsed)} funded PhD post(s) from LinkedIn for '{f}' in {c}")
                        for item in parsed:
                            key = item["professor_name"].strip().lower()
                            if key not in seen_keys:
                                seen_keys.add(key)
                                all_leads.append(item)
                except Exception as exc:
                    log(f"LinkedIn search error for '{kw}': {exc}")
                await asyncio.sleep(1.0)

        # 2. Web / Academic Directory search (OpenAlex) when linkedin_only is False
        if not linkedin_only:
            for f in fields[:4]:
                for c in countries[:4]:
                    log(f"Web/OpenAlex search: '{f}' in {c} (time_range={time_range})")
                    web_leads = await _search_openalex_leads(client, f, c, time_range)
                    added = 0
                    for item in web_leads:
                        key = item["professor_name"].strip().lower()
                        if key not in seen_keys:
                            seen_keys.add(key)
                            all_leads.append(item)
                            added += 1
                    log(f"Added {added} verified academic PI lead(s) from OpenAlex for '{f}' in {c}")

    log(f"Search complete: {len(all_leads)} total unique leads compiled.")
    return all_leads, logs
