import json
import os
import re
import threading
import time
import xml.etree.ElementTree as ET
from datetime import date, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urljoin, urlparse
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup
from dateutil import parser as date_parser

# ================= SETTINGS =================
HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", 8000))
REFRESH_HOURS = 6
IST = ZoneInfo("Asia/Kolkata")

CATEGORIES = [
    "Call for Papers",
    "Call for Blogs",
    "Essay",
    "Case Competition",
    "Arbitration Competitions",
]

# Primary sources per category (tier 1: searched first)
PRIMARY_SOURCES: dict[str, list[str]] = {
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
    ],
    "Essay": [
        "https://www.lawctopus.com/category/opportunities-events/essay-competitions/",
        "https://lawbhoomi.com/category/opportunities/essay-competitions/",
    ],
    "Case Competition": [
        "https://unstop.com/case-competitions?oppstatus=open",
    ],
    "Arbitration Competitions": [
        "https://www.lawctopus.com/category/opportunities-events/competitions/moot-courts/feed/",
        "https://lawbhoomi.com/category/opportunities/moot-court/",
    ],
}

# General fallback sources per category (tier 2: searched after primary sources)
GENERAL_SOURCES: dict[str, list[str]] = {
    "Call for Papers": [
        "https://www.lawctopus.com/category/opportunities-events/call-for-papers-seminars/feed/",
        "https://www.scconline.com/blog/post/category/lawschoolnews/callforpapers/feed/",
        "https://www.allconferencealert.com/law",
    ],
    "Call for Blogs": [
        "https://www.lawctopus.com/feed/",
        "https://lawbhoomi.com/category/opportunities/call-for-blogs/feed/",
    ],
    "Essay": [
        "https://www.lawctopus.com/category/opportunities-events/competitions/essay-writing/feed/",
        "https://www.barandbench.com/Law-School",
        "https://lawlex.org/lex-bulletin",
    ],
    "Case Competition": [
        "https://unstop.com/api/public/opportunity/search-result?opportunity=competitions&per_page=30&oppstatus=open",
        "https://www.lawctopus.com/category/opportunities-events/competitions/feed/",
    ],
    "Arbitration Competitions": [
        "https://www.lawctopus.com/feed/",
        "https://www.livelaw.in/lawschool",
    ],
}

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
    ),
    "Accept": "application/json, application/rss+xml, text/html;q=0.9",
}

STATE_LOCK = threading.Lock()
FEED_STATE: dict[str, Any] = {
    "updated_at": "Starting...",
    "today": datetime.now(IST).date().isoformat(),
    "refresh_hours": REFRESH_HOURS,
    "total_active": 0,
    "categories": {c: [] for c in CATEGORIES},
}


def today_ist() -> date:
    return datetime.now(IST).date()


def parse_deadline(text: str, ref_year: int) -> date | None:
    if not text:
        return None
    patterns = [
        r"(?:deadline|last date|submit by|closes on|registration ends|due on|last date of submission|submission deadline)[:\s\-]*([A-Za-z0-9,\s/\-]{6,32})",
        r"\b(\d{1,2}(?:st|nd|rd|th)?\s+(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)[a-z]*[\s,]+\d{4})\b",
        r"\b((?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)[a-z]*\s+\d{1,2}(?:st|nd|rd|th)?[\s,]+\d{4})\b",
        r"\b(\d{1,2}[/\-]\d{1,2}[/\-]\d{4})\b",
    ]
    for pat in patterns:
        for match in re.findall(pat, text, flags=re.IGNORECASE):
            cleaned = re.sub(r"\b(\d{1,2})(st|nd|rd|th)\b", r"\1", match.strip(), flags=re.IGNORECASE)
            try:
                dt = date_parser.parse(cleaned, fuzzy=True, dayfirst=True, default=datetime(ref_year, 1, 1)).date()
                if 2025 <= dt.year <= 2030:
                    return dt
            except (ValueError, OverflowError):
                continue
    return None


def scrape_rss(url: str, category: str, tier: int, source_label: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    ref_year = today_ist().year
    r = requests.get(url, headers=HEADERS, timeout=20)
    r.raise_for_status()
    root = ET.fromstring(r.text)

    for node in root.findall(".//item"):
        title = (node.findtext("title") or "").strip()
        link = (node.findtext("link") or "").strip()
        raw_desc = node.findtext("description") or ""
        desc = BeautifulSoup(raw_desc, "html.parser").get_text(" ", strip=True)
        dl = parse_deadline(f"{title} {desc}", ref_year)
        if not title or not link or not dl:
            continue
        items.append({
            "title": title,
            "category": category,
            "tier": tier,
            "source": source_label,
            "deadline": dl.isoformat(),
            "url": link,
            "details": desc[:150] + ("..." if len(desc) > 150 else ""),
        })
    return items


def scrape_unstop_json(url: str, category: str, tier: int) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    r = requests.get(url, headers=HEADERS, timeout=20)
    r.raise_for_status()
    rows = r.json().get("data", {}).get("data", [])

    for row in rows:
        title = (row.get("title") or "").strip()
        pub_url = (row.get("public_url") or "").strip()
        if not title or not pub_url:
            continue
        full_url = pub_url if pub_url.startswith("http") else f"https://unstop.com/{pub_url.lstrip('/')}"
        regn = row.get("regnRequirements") or {}
        raw_end = regn.get("end_regn_dt") or row.get("end_date") or ""
        if not raw_end:
            continue
        try:
            dl = date_parser.isoparse(raw_end).astimezone(IST).date()
        except Exception:
            try:
                dl = date_parser.parse(raw_end).date()
            except Exception:
                continue

        org = ((row.get("organisation") or {}).get("name") or "Unstop").strip()
        items.append({
            "title": title,
            "category": category,
            "tier": tier,
            "source": "Unstop",
            "deadline": dl.isoformat(),
            "url": full_url,
            "details": f"Organiser: {org}",
        })
    return items


def scrape_html_page(url: str, category: str, tier: int, source_label: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    ref_year = today_ist().year
    r = requests.get(url, headers=HEADERS, timeout=20)
    r.raise_for_status()
    soup = BeautifulSoup(r.text, "html.parser")

    seen_links: set[str] = set()
    for a in soup.find_all("a", href=True):
        title = " ".join(a.get_text(" ", strip=True).split())
        href = urljoin(url, a["href"].strip())
        if len(title) < 18 or href in seen_links:
            continue
        if not href.startswith(("http://", "https://")):
            continue

        parent = a.find_parent(["article", "li", "div", "tr"])
        context_text = parent.get_text(" ", strip=True) if parent else title
        dl = parse_deadline(context_text, ref_year)
        if not dl:
            continue

        seen_links.add(href)
        items.append({
            "title": title[:160],
            "category": category,
            "tier": tier,
            "source": source_label,
            "deadline": dl.isoformat(),
            "url": href,
            "details": context_text[:150] + ("..." if len(context_text) > 150 else ""),
        })
    return items


def fetch_source(url: str, category: str, tier: int) -> list[dict[str, Any]]:
    domain = urlparse(url).netloc.replace("www.", "")
    source_label = domain.split(".")[0].title() if domain else "Source"
    if "unstop.com/api/" in url:
        return scrape_unstop_json(url, category, tier)
    if url.endswith("/feed/") or "rss" in url or "feed" in url:
        return scrape_rss(url, category, tier, source_label)
    return scrape_html_page(url, category, tier, source_label)


def sync_data() -> dict[str, Any]:
    today = today_ist()
    grouped: dict[str, list[dict[str, Any]]] = {c: [] for c in CATEGORIES}
    seen_urls: set[str] = set()
    total_active = 0

    for cat in CATEGORIES:
        ordered_urls = [
            (u, 1) for u in PRIMARY_SOURCES.get(cat, [])
        ] + [
            (u, 2) for u in GENERAL_SOURCES.get(cat, [])
        ]

        cat_items: list[dict[str, Any]] = []
        for url, tier in ordered_urls:
            try:
                pulled = fetch_source(url, cat, tier)
            except Exception as e:
                print(f"[{cat} | Tier {tier}] Skipped {url}: {e}")
                continue

            for item in pulled:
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

        cat_items.sort(key=lambda x: (x["deadline"], x["tier"], x["title"].lower()))
        grouped[cat] = cat_items
        total_active += len(cat_items)

    snapshot = {
        "updated_at": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST"),
        "today": today.isoformat(),
        "refresh_hours": REFRESH_HOURS,
        "total_active": total_active,
        "categories": grouped,
    }

    with STATE_LOCK:
        FEED_STATE.clear()
        FEED_STATE.update(snapshot)

    print(f"[{snapshot['updated_at']}] Active opportunities: {total_active}")
    return snapshot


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
    <button data-cat="Arbitration Competitions">Arbitration Competitions</button>
    <button class="sync" id="syncBtn">Update Now</button>
  </div>
  <main id="app"></main>
  <script>
    const CATS = [
      "Call for Papers",
      "Call for Blogs",
      "Essay",
      "Case Competition",
      "Arbitration Competitions"
    ];
    let data = null;
    let selectedCat = "ALL";

    function todayStr() {
      return new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Kolkata" }).format(new Date());
    }
    function esc(v) {
      return String(v ?? "")
        .replaceAll("&", "&")
        .replaceAll("<", "<")
        .replaceAll(">", ">")
                .replaceAll('"', "&quot;")
        .replaceAll("'", "'");
    }
    function safeLink(u) {
      try {
        const p = new URL(u);
        return (p.protocol === "https:" || p.protocol === "http:") ? p.href : "#";
      } catch (e) {
        return "#";
      }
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
            return (a.tier ?? 9) - (b.tier ?? 9) || a.title.localeCompare(b.title);
          });

        const sec = document.createElement("section");
        sec.className = "box";
        const bodyRows = list.map((x) => `
          <tr>
            <td class="dl">${esc(x.deadline)}</td>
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
            : `<p class="muted">No active opportunities in this category.</p>`}
        `;
        root.appendChild(sec);
      });
    }
    async function load(url = "/api/data") {
      const res = await fetch(url + "?t=" + Date.now());
      data = await res.json();
      document.getElementById("info").textContent =
        `Updated: ${data.updated_at} | Auto-refresh: every ${data.refresh_hours}h | Active from ${todayStr()} onward: ${data.total_active}`;
      draw();
    }
    document.querySelectorAll("#catBar button[data-cat]").forEach((b) => {
      b.addEventListener("click", () => {
        document.querySelectorAll("#catBar button[data-cat]").forEach((el) => el.classList.remove("active"));
        b.classList.add("active");
        selectedCat = b.dataset.cat;
        draw();
      });
    });
    document.getElementById("syncBtn").addEventListener("click", () => load("/api/sync"));
    load();
  </script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        p = urlparse(self.path).path
        if p in ("/", "/index.html"):
            raw_bytes = PAGE_HTML.encode("utf-8")
            ctype = "text/html; charset=utf-8"
        elif p == "/api/data":
            with STATE_LOCK:
                raw_bytes = json.dumps(FEED_STATE, ensure_ascii=False).encode("utf-8")
            ctype = "application/json; charset=utf-8"
        elif p == "/api/sync":
            raw_bytes = json.dumps(sync_data(), ensure_ascii=False).encode("utf-8")
            ctype = "application/json; charset=utf-8"
        else:
            self.send_response(404)
            self.end_headers()
            return

        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(raw_bytes)))
        self.end_headers()
        self.wfile.write(raw_bytes)

    def log_message(self, format: str, *args: Any) -> None:
        return


def main() -> None:
    sync_data()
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