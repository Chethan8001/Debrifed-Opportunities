import json
import os
import re
import threading
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup
from dateutil import parser as date_parser
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ================= SETTINGS =================
HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", 8000))
REFRESH_HOURS = 6
IST = ZoneInfo("Asia/Kolkata")
CACHE_FILE = Path(__file__).resolve().with_name("cache_state.json")

CATEGORIES = [
    "Call for Papers",
    "Call for Blogs",
    "Essay",
    "Case Competition",
]

# Exclusive sources per category (exact user-provided URLs only)
CATEGORY_SOURCES: dict[str, list[str]] = {
    "Call for Papers": [
        "https://www.lawctopus.com/category/opportunities-events/call-for-papers/",
        "https://lawbhoomi.com/category/opportunities/call-for-papers/",
        "https://www.livelaw.in/lawschool/call-for-papers",
        "https://www.legalbites.in/categories/opportunities/call-for-papers",
        "https://www.scconline.com/blog/post/category/lawschoolnews/callforpapers/",
        "https://thelawcademy.in/resource_category/call-for-papers/",
    ],
    "Call for Blogs": [
        "https://www.lawctopus.com/category/opportunities-events/call-for-blogs/",
        "https://lawbhoomi.com/category/opportunities/call-for-blogs/",
        "https://thelawcademy.in/resource_category/call-for-blogs/page/3/",
        "https://lawlit.in/papers-and-publications",
        "https://www.lawof.in/category/call-for-blogs",
        "https://www.legalbites.in/categories/opportunities/call-for-papers",
    ],
    "Essay": [
        "https://www.lawctopus.com/category/opportunities-events/essay-competitions/",
        "https://lawbhoomi.com/category/opportunities/essay-competitions/",
    ],
    "Case Competition": [
        "https://unstop.com/case-competitions?oppstatus=open",
    ],
}

EXCLUDE_COURSE_KEYWORDS = (
    "6-month course",
    "2-month course",
    "3-month course",
    "1-month course",
    "month course on",
    "law school",
    "diploma",
    "bootcamp",
    "masterclass",
    "register by",
    "live sessions",
)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json;q=0.8,*/*;q=0.7",
    "Accept-Language": "en-IN,en-US;q=0.9,en;q=0.8",
    "Referer": "https://www.google.com/",
    "Cache-Control": "no-cache",
}


def make_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(total=2, backoff_factor=0.6, status_forcelist=[429, 500, 502, 503, 504])
    adapter = HTTPAdapter(max_retries=retry)
    s.mount("http://", adapter)
    s.mount("https://", adapter)
    s.headers.update(HEADERS)
    return s


SESSION = make_session()

STATE_LOCK = threading.Lock()
SYNC_IN_PROGRESS = False
LAST_SYNC_EPOCH = 0.0

FEED_STATE: dict[str, Any] = {
    "updated_at": "Syncing...",
    "today": datetime.now(IST).date().isoformat(),
    "refresh_hours": REFRESH_HOURS,
    "syncing": True,
    "total_active": 0,
    "sources_ok": 0,
    "sources_failed": 0,
    "categories": {c: [] for c in CATEGORIES},
}


def today_ist() -> date:
    return datetime.now(IST).date()


def _normalize_year(y: int) -> int:
    if 0 <= y <= 99:
        return 2000 + y
    return y


def load_cache_if_available() -> None:
    if not CACHE_FILE.exists():
        return
    try:
        raw = json.loads(CACHE_FILE.read_text(encoding="utf-8"))
        if isinstance(raw, dict) and isinstance(raw.get("categories"), dict):
            with STATE_LOCK:
                for c in CATEGORIES:
                    if not isinstance(raw["categories"].get(c), list):
                        raw["categories"][c] = []
                FEED_STATE.clear()
                FEED_STATE.update(raw)
                FEED_STATE["syncing"] = True
    except Exception as e:
        print(f"[CACHE] Could not load cache: {e}")


def save_cache(snapshot: dict[str, Any]) -> None:
    try:
        to_save = dict(snapshot)
        to_save["syncing"] = False
        CACHE_FILE.write_text(json.dumps(to_save, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        print(f"[CACHE] Could not save cache: {e}")


def parse_deadline(text: str, ref_date: date) -> date | None:
    if not text:
        return None

    norm = re.sub(r"[\u2010-\u2015]", "-", text)
    norm = re.sub(r"\b(\d{1,2})(st|nd|rd|th)\b", r"\1", norm, flags=re.IGNORECASE)

    month_names = (
        r"(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)"
        r"[a-z]*"
    )

    candidates: list[str] = []
    patterns = [
        rf"(?:deadline|last date|submit by|closes on|registration ends|due on|last date of submission|submission deadline|before|on or before)[:\s\-]*([A-Za-z0-9,./\- ]{{4,34}})",
        rf"\b(\d{{1,2}}\s+{month_names}(?:[\s,]+(?:\d{{4}}|\d{{2}}))?)\b",
        rf"\b({month_names}\s+\d{{1,2}}(?:[\s,]+(?:\d{{4}}|\d{{2}}))?)\b",
        r"\b(\d{1,2}[/\-.]\d{1,2}[/\-.](?:\d{4}|\d{2}))\b",
        r"\b(\d{4}[/\-.]\d{1,2}[/\-.]\d{1,2})\b",
    ]

    for pat in patterns:
        for match in re.findall(pat, norm, flags=re.IGNORECASE):
            cand = re.split(r"\s+(?:by|at|on|for|in)\s+", match.strip(), maxsplit=1)[0]
            cand = re.split(
                r"\s+-\s+(?=\d{1,2}\s+" + month_names + r"|" + month_names + r"\s+\d{1,2})",
                cand,
                maxsplit=1,
            )[0]
            cand = cand.strip(" ,.-:/")
            if cand:
                candidates.append(cand)

    default_dt = datetime(ref_date.year, ref_date.month, ref_date.day)

    for cand in candidates:
        has_4digit_year = bool(re.search(r"\b(19|20)\d{2}\b", cand))
        has_2digit_year = bool(re.search(r"[/\-.]\d{2}$|\s+\d{2}$", cand))
        try:
            dt = date_parser.parse(cand, fuzzy=True, dayfirst=True, default=default_dt).date()
            if has_2digit_year and not has_4digit_year:
                dt = dt.replace(year=_normalize_year(dt.year % 100))
            elif not has_4digit_year and not has_2digit_year and dt < ref_date:
                dt = dt.replace(year=ref_date.year + 1)
            if 2025 <= dt.year <= 2030:
                return dt
        except (ValueError, OverflowError):
            continue

    return None


def is_irrelevant_item(title: str, context_text: str, url: str, category: str) -> bool:
    combined = f"{title} {context_text} {url}".lower()
    if any(kw in combined for kw in EXCLUDE_COURSE_KEYWORDS):
        return True
    if category == "Call for Blogs":
        if "course" in title.lower() or "webinar" in title.lower() or "workshop" in title.lower():
            return True
    return False


def scrape_rss(url: str, category: str, source_label: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    ref_date = today_ist()
    r = SESSION.get(url, timeout=15)
    r.raise_for_status()
    root = ET.fromstring(r.text)

    for node in root.findall(".//item"):
        title = (node.findtext("title") or "").strip()
        link = (node.findtext("link") or "").strip()
        raw_desc = node.findtext("description") or ""
        desc = BeautifulSoup(raw_desc, "html.parser").get_text(" ", strip=True)
        if not title or not link or is_irrelevant_item(title, desc, link, category):
            continue
        dl = parse_deadline(f"{title} {desc}", ref_date)
        if not dl:
            continue
        items.append({
            "title": title,
            "category": category,
            "source": source_label,
            "deadline": dl.isoformat(),
            "url": link,
            "details": desc[:150] + ("..." if len(desc) > 150 else ""),
        })
    return items


def scrape_unstop_competitions(category: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    today = today_ist()
    api_urls = [
        "https://unstop.com/api/public/opportunity/search-result?opportunity=case-competitions&per_page=40&oppstatus=open",
        "https://unstop.com/api/public/opportunity/search-result?opportunity=competitions&per_page=40&oppstatus=open",
    ]
    seen: set[str] = set()
    for api_url in api_urls:
        try:
            r = SESSION.get(api_url, timeout=15)
            r.raise_for_status()
            rows = r.json().get("data", {}).get("data", [])
        except Exception:
            continue

        for row in rows:
            title = (row.get("title") or "").strip()
            pub_url = (row.get("public_url") or "").strip()
            if not title or not pub_url:
                continue
            full_url = pub_url if pub_url.startswith("http") else f"https://unstop.com/{pub_url.lstrip('/')}"
            if full_url in seen:
                continue
            regn = row.get("regnRequirements") or {}
            raw_end = regn.get("end_regn_dt") or row.get("end_date") or ""
            if not raw_end:
                continue
            try:
                dl = date_parser.isoparse(raw_end).astimezone(IST).date()
            except Exception:
                dl = parse_deadline(raw_end, today)
            if not dl or dl < today:
                continue
            seen.add(full_url)
            org = ((row.get("organisation") or {}).get("name") or "Unstop").strip()
            items.append({
                "title": title[:160],
                "category": category,
                "source": "Unstop",
                "deadline": dl.isoformat(),
                "url": full_url,
                "details": f"Organiser: {org}",
            })
        if items:
            break
    return items


def scrape_html_page(url: str, category: str, source_label: str) -> list[dict[str, Any]]:
    if "unstop.com" in url and category == "Case Competition":
        api_items = scrape_unstop_competitions(category)
        if api_items:
            return api_items

    items: list[dict[str, Any]] = []
    ref_date = today_ist()
    r = SESSION.get(url, timeout=15)
    r.raise_for_status()
    soup = BeautifulSoup(r.text, "html.parser")

    main_area = soup.find(["main"]) or soup
    seen_links: set[str] = set()

    for a in main_area.find_all("a", href=True):
        title = " ".join(a.get_text(" ", strip=True).split())
        href = urljoin(url, a["href"].strip())
        if len(title) < 10 or href in seen_links:
            continue
        if not href.startswith(("http://", "https://")):
            continue
        if href.rstrip("/") == url.rstrip("/"):
            continue

        card = a.find_parent(["article", "li", "tr"])
        if card:
            context_text = card.get_text(" ", strip=True)
        else:
            parent_div = a.find_parent("div")
            raw_div_text = parent_div.get_text(" ", strip=True) if parent_div else title
            context_text = raw_div_text[:450] if len(raw_div_text) > 450 else raw_div_text

        if is_irrelevant_item(title, context_text, href, category):
            continue

        dl = parse_deadline(f"{title} {context_text}", ref_date)
        if not dl:
            continue

        seen_links.add(href)
        items.append({
            "title": title[:160],
            "category": category,
            "source": source_label,
            "deadline": dl.isoformat(),
            "url": href,
            "details": context_text[:150] + ("..." if len(context_text) > 150 else ""),
        })
    return items


def fetch_source(url: str, category: str) -> list[dict[str, Any]]:
    domain = urlparse(url).netloc.replace("www.", "")
    source_label = domain.split(".")[0].title() if domain else "Source"
    if "unstop.com" in url and category == "Case Competition":
        return scrape_unstop_competitions(category)
    if url.endswith("/feed/") or "rss" in url or "feed" in url:
        return scrape_rss(url, category, source_label)
    return scrape_html_page(url, category, source_label)


def sync_data() -> dict[str, Any]:
    global SYNC_IN_PROGRESS, LAST_SYNC_EPOCH
    with STATE_LOCK:
        if SYNC_IN_PROGRESS:
            return dict(FEED_STATE)
        SYNC_IN_PROGRESS = True
        FEED_STATE["syncing"] = True

    try:
        today = today_ist()
        grouped: dict[str, list[dict[str, Any]]] = {c: [] for c in CATEGORIES}
        tasks: list[tuple[str, str]] = []

        for cat in CATEGORIES:
            for u in CATEGORY_SOURCES.get(cat, []):
                tasks.append((cat, u))

        raw_by_cat: dict[str, list[dict[str, Any]]] = {c: [] for c in CATEGORIES}
        sources_ok = 0
        sources_failed = 0

        with ThreadPoolExecutor(max_workers=8) as pool:
            future_map = {
                pool.submit(fetch_source, url, cat): (cat, url)
                for cat, url in tasks
            }
            for fut in as_completed(future_map):
                cat, url = future_map[fut]
                try:
                    pulled = fut.result()
                    raw_by_cat[cat].extend(pulled)
                    sources_ok += 1
                    print(f"[OK] {cat} | {url} -> {len(pulled)} items")
                except Exception as e:
                    sources_failed += 1
                    print(f"[FAIL] {cat} | {url} -> {e}")

        seen_urls: set[str] = set()
        total_active = 0

        for cat in CATEGORIES:
            cat_items: list[dict[str, Any]] = []
            for item in raw_by_cat[cat]:
                u = item["url"].strip()
                if not u or u in seen_urls:
                    continue
                try:
                    d = date.fromisoformat(item["deadline"])
                except ValueError:
                    continue
                if d < today:
                    continue
                seen_urls.add(u)
                cat_items.append(item)

            cat_items.sort(key=lambda x: (x["deadline"], x["title"].lower()))
            grouped[cat] = cat_items
            total_active += len(cat_items)

        snapshot = {
            "updated_at": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST"),
            "today": today.isoformat(),
            "refresh_hours": REFRESH_HOURS,
            "syncing": False,
            "total_active": total_active,
            "sources_ok": sources_ok,
            "sources_failed": sources_failed,
            "categories": grouped,
        }

        with STATE_LOCK:
            FEED_STATE.clear()
            FEED_STATE.update(snapshot)
            LAST_SYNC_EPOCH = time.time()

        save_cache(snapshot)
        print(f"[{snapshot['updated_at']}] Active: {total_active} (OK: {sources_ok}, Failed: {sources_failed})")
        return snapshot
    finally:
        with STATE_LOCK:
            SYNC_IN_PROGRESS = False
            FEED_STATE["syncing"] = False


def trigger_sync_async() -> dict[str, Any]:
    with STATE_LOCK:
        already_running = SYNC_IN_PROGRESS
        current = dict(FEED_STATE)
        current["syncing"] = True

    if not already_running:
        threading.Thread(target=sync_data, daemon=True).start()
    return current


def maybe_refresh_if_stale() -> None:
    with STATE_LOCK:
        running = SYNC_IN_PROGRESS
        stale = (time.time() - LAST_SYNC_EPOCH) >= (REFRESH_HOURS * 3600)
    if not running and stale:
        threading.Thread(target=sync_data, daemon=True).start()


def scheduler_thread() -> None:
    while True:
        time.sleep(REFRESH_HOURS * 3600)
        sync_data()


PAGE_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Business & Law Opportunities</title>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; margin: 0; background: #f4f6f9; color: #111827; }
    header { background: #111827; color: #fff; padding: 1.4rem 2rem; }
    header h1 { margin: 0; font-size: 1.45rem; }
    header p { margin: 0.35rem 0 0; color: #d1d5db; font-size: 0.9rem; }
    .bar { max-width: 1140px; margin: 1.1rem auto 0; padding: 0 1rem; display: flex; gap: 0.5rem; flex-wrap: wrap; }
    button { border: 1px solid #cbd5e1; background: #fff; padding: 0.45rem 0.85rem; border-radius: 6px; cursor: pointer; font-weight: 600; font-size: 0.88rem; }
    button.active { background: #1d4ed8; color: #fff; border-color: #1d4ed8; }
    button.sync { margin-left: auto; background: #111827; color: #fff; border-color: #111827; }
    button.sync:disabled { opacity: 0.65; cursor: wait; }
    main { max-width: 1140px; margin: 1rem auto 3rem; padding: 0 1rem; }
    .box { background: #fff; border-radius: 10px; padding: 1.2rem 1.4rem; margin-bottom: 1.3rem; box-shadow: 0 1px 3px rgba(0,0,0,0.08); }
    .box-head { display: flex; justify-content: space-between; align-items: baseline; border-bottom: 1px solid #e5e7eb; padding-bottom: 0.5rem; margin-bottom: 0.8rem; }
    .box-head h2 { margin: 0; font-size: 1.15rem; }
    .muted { color: #6b7280; font-size: 0.85rem; }
    table { width: 100%; border-collapse: collapse; font-size: 0.92rem; }
    th, td { text-align: left; padding: 0.6rem 0.45rem; border-bottom: 1px solid #f1f5f9; vertical-align: top; }
    .dl { font-weight: 700; color: #b91c1c; white-space: nowrap; }
    .tag { display: inline-block; padding: 0.15rem 0.55rem; border-radius: 999px; font-size: 0.75rem; font-weight: 700; background: #e0e7ff; color: #1e40af; }
    a.link { color: #1d4ed8; font-weight: 600; text-decoration: none; white-space: nowrap; }
    a.link:hover { text-decoration: underline; }
    .sub { display: block; color: #6b7280; font-size: 0.82rem; margin-top: 0.2rem; }
  </style>
</head>
<body>
  <header>
    <h1>Business & Law Opportunities</h1>
    <p id="info">Loading...</p>
  </header>
  <div class="bar" id="catBar">
    <button class="active" data-cat="ALL">All Categories</button>
    <button data-cat="Call for Papers">Call for Papers</button>
    <button data-cat="Call for Blogs">Call for Blogs</button>
    <button data-cat="Essay">Essay</button>
    <button data-cat="Case Competition">Case Competition</button>
    <button class="sync" id="syncBtn">Update Now</button>
  </div>
  <main id="app"></main>
  <script>
    const CATS = [
      "Call for Papers",
      "Call for Blogs",
      "Essay",
      "Case Competition"
    ];
    let data = null;
    let selectedCat = "ALL";
    let pollTimer = null;

    function todayStr() {
      return new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Kolkata" }).format(new Date());
    }
    function esc(v) {
      return String(v ?? "")
        .replaceAll(String.fromCharCode(38), String.fromCharCode(38) + "amp;")
        .replaceAll(String.fromCharCode(60), String.fromCharCode(38) + "lt;")
        .replaceAll(String.fromCharCode(62), String.fromCharCode(38) + "gt;")
        .replaceAll(String.fromCharCode(34), String.fromCharCode(38) + "quot;")
        .replaceAll(String.fromCharCode(39), String.fromCharCode(38) + "#39;");
    }
    function safeLink(u) {
      try {
        const p = new URL(u);
        return (p.protocol === "https:" || p.protocol === "http:") ? p.href : "#";
      } catch (e) {
        return "#";
      }
    }
    function formatDeadline(rawVal) {
      const s = String(rawVal || "").trim();
      const isoMatch = /^(\d{4})-(\d{2})-(\d{2})$/.exec(s);
      let dObj = null;
      if (isoMatch) {
        dObj = new Date(Date.UTC(parseInt(isoMatch[1], 10), parseInt(isoMatch[2], 10) - 1, parseInt(isoMatch[3], 10)));
      } else {
        const parsedMs = Date.parse(s);
        if (!Number.isNaN(parsedMs)) {
          dObj = new Date(parsedMs);
        }
      }
      if (!dObj || Number.isNaN(dObj.getTime())) return esc(s);
      const day = dObj.getUTCDate();
      const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
      const mon = months[dObj.getUTCMonth()];
      const yr = dObj.getUTCFullYear();
      const mod100 = day % 100;
      let suf = "th";
      if (mod100 < 11 || mod100 > 13) {
        if (day % 10 === 1) suf = "st";
        else if (day % 10 === 2) suf = "nd";
        else if (day % 10 === 3) suf = "rd";
      }
      return `${day}${suf} ${mon} ${yr}`;
    }
    function draw() {
      if (!data) return;
      const root = document.getElementById("app");
      const today = todayStr();
      root.innerHTML = "";

      const visibleCats = selectedCat === "ALL" ? CATS : CATS.filter((c) => c === selectedCat);

      visibleCats.forEach((cat) => {
        const list = ((data.categories && data.categories[cat]) || [])
          .filter((x) => x.deadline && x.deadline >= today)
          .sort((a, b) => {
            if (a.deadline !== b.deadline) return a.deadline.localeCompare(b.deadline);
            return a.title.localeCompare(b.title);
          });

        const sec = document.createElement("section");
        sec.className = "box";
        const bodyRows = list.map((x) => `
          <tr>
            <td class="dl">${esc(formatDeadline(x.deadline))}</td>
            <td><span class="tag">${esc(x.source)}</span></td>
            <td><strong>${esc(x.title)}</strong>${x.details ? `<span class="sub">${esc(x.details)}</span>` : ""}</td>
            <td><a class="link" href="${safeLink(x.url)}" target="_blank" rel="noopener noreferrer">Open -></a></td>
          </tr>
        `).join("");

        sec.innerHTML = `
          <div class="box-head">
            <h2>${esc(cat)}</h2>
            <span class="muted">${list.length} active</span>
          </div>
          ${list.length
            ? `<table><thead><tr><th>Deadline</th><th>Portal</th><th>Opportunity</th><th>Source Link</th></tr></thead><tbody>${bodyRows}</tbody></table>`
            : `<p class="muted">${data.syncing ? "Refreshing opportunities..." : "No active opportunities in this category."}</p>`}
        `;
        root.appendChild(sec);
      });
    }
    function updateUiState() {
      if (!data) return;
      const btn = document.getElementById("syncBtn");
      btn.disabled = Boolean(data.syncing);
      btn.textContent = data.syncing ? "Syncing..." : "Update Now";
      const syncLabel = data.syncing ? " | Refreshing sources in background..." : "";
      document.getElementById("info").textContent =
        `Updated: ${data.updated_at} | Auto-refresh: every ${data.refresh_hours}h | Active from ${todayStr()} onward: ${data.total_active} | Sources OK: ${data.sources_ok ?? "-"}${syncLabel}`;
      draw();
      if (data.syncing && !pollTimer) {
        pollTimer = setInterval(() => load("/api/data", false), 2500);
      } else if (!data.syncing && pollTimer) {
        clearInterval(pollTimer);
        pollTimer = null;
      }
    }
    async function load(url = "/api/data", triggerAsync = false) {
      const endpoint = triggerAsync ? "/api/sync" : url;
      const res = await fetch(endpoint + "?t=" + Date.now());
      data = await res.json();
      updateUiState();
    }
    document.querySelectorAll("#catBar button[data-cat]").forEach((b) => {
      b.addEventListener("click", () => {
        document.querySelectorAll("#catBar button[data-cat]").forEach((el) => el.classList.remove("active"));
        b.classList.add("active");
        selectedCat = b.dataset.cat;
        draw();
      });
    });
    document.getElementById("syncBtn").addEventListener("click", () => load("/api/sync", true));
    load("/api/data", false);
  </script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        p = urlparse(self.path).path
        if p in ("/", "/index.html"):
            maybe_refresh_if_stale()
            raw_bytes = PAGE_HTML.encode("utf-8")
            ctype = "text/html; charset=utf-8"
            status = 200
        elif p == "/api/data":
            maybe_refresh_if_stale()
            with STATE_LOCK:
                payload = dict(FEED_STATE)
                payload["syncing"] = SYNC_IN_PROGRESS
                raw_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            ctype = "application/json; charset=utf-8"
            status = 200
        elif p == "/api/sync":
            payload = trigger_sync_async()
            raw_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            ctype = "application/json; charset=utf-8"
            status = 202
        else:
            self.send_response(404)
            self.end_headers()
            return

        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(raw_bytes)))
        self.end_headers()
        self.wfile.write(raw_bytes)

    def log_message(self, format: str, *args: Any) -> None:
        return


def main() -> None:
    load_cache_if_available()
    threading.Thread(target=sync_data, daemon=True).start()
    threading.Thread(target=scheduler_thread, daemon=True).start()
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"Open http://127.0.0.1:{PORT} in your browser (auto-updates every {REFRESH_HOURS}h)")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
        srv.shutdown()


if __name__ == "__main__":
    main()