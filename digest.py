"""
TApro Daily Digest — chạy độc lập, không cần DB.
Crawl tin → Gemini score → Tạo bản tin → Gửi Email.
"""
import difflib
import gzip
import imaplib
import io
import json
import os
import re
import smtplib
import threading
import time
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta

VN_TZ = timezone(timedelta(hours=7))   # UTC+7, dùng thống nhất thay cho now_vn()


def now_vn() -> datetime:
    """Trả về datetime hiện tại theo giờ Việt Nam (UTC+7), chạy đúng cả local lẫn GitHub Actions."""
    return datetime.now(VN_TZ)
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from html.parser import HTMLParser

import requests
from pypdf import PdfReader

# ─── Global Gemini rate limiter (15 RPM = 1 req / 4s) ────────────────────────
_GEMINI_LOCK      = threading.Lock()
_GEMINI_LAST_CALL = 0.0
_GEMINI_MIN_GAP   = 4.1   # giây giữa 2 lần gọi API (4.1s ≈ 14.6 RPM, safe dưới 15)

def _gemini_wait():
    """Chờ đủ khoảng cách tối thiểu giữa các lần gọi Gemini (global, thread-safe)."""
    global _GEMINI_LAST_CALL
    with _GEMINI_LOCK:
        gap = time.time() - _GEMINI_LAST_CALL
        if gap < _GEMINI_MIN_GAP:
            time.sleep(_GEMINI_MIN_GAP - gap)
        _GEMINI_LAST_CALL = time.time()

# ─── Config (đọc từ env / GitHub Secrets) ────────────────────────────────────
GEMINI_KEY   = os.environ["GEMINI_API_KEY"]
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
GEMINI_FALLBACK_MODEL = os.getenv("GEMINI_FALLBACK_MODEL", "gemini-3.1-flash-lite")
EMAIL_SENDER   = os.getenv("EMAIL_SENDER", "")
EMAIL_PASSWORD = os.getenv("EMAIL_APP_PASSWORD", "")
EMAIL_RECIPIENT = os.getenv("EMAIL_RECIPIENT", "")
EMAIL_RETENTION_DAYS = int(os.getenv("EMAIL_RETENTION_DAYS", "30"))
MIN_SCORE    = int(os.getenv("MIN_SCORE", "7"))

_GEMINI_503_STREAK = 0
_GEMINI_USE_FALLBACK = False


def _gemini_models_order() -> list[str]:
    """Trả về thứ tự model gọi API; nếu model chính liên tục 503 thì ưu tiên fallback ngay."""
    models: list[str] = []
    if _GEMINI_USE_FALLBACK and GEMINI_FALLBACK_MODEL and GEMINI_FALLBACK_MODEL != GEMINI_MODEL:
        models.append(GEMINI_FALLBACK_MODEL)
        models.append(GEMINI_MODEL)
    else:
        models.append(GEMINI_MODEL)
        if GEMINI_FALLBACK_MODEL and GEMINI_FALLBACK_MODEL != GEMINI_MODEL:
            models.append(GEMINI_FALLBACK_MODEL)
    return models


def _gemini_generate(payload: dict, timeout: int = 90, label: str = "gemini",
                     retries_per_model: int = 2, wait_base: int = 20) -> str:
    """Gọi Gemini generateContent có rate limit và tự động fallback sang GEMINI_FALLBACK_MODEL khi gặp 503/429."""
    global _GEMINI_503_STREAK, _GEMINI_USE_FALLBACK
    last_err = ""
    for model in _gemini_models_order():
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
        for attempt in range(retries_per_model):
            try:
                _gemini_wait()
                r = requests.post(url, json=payload, params={"key": GEMINI_KEY}, timeout=timeout)
                if r.status_code in (429, 500, 502, 503, 504):
                    last_err = f"{model} HTTP {r.status_code}: {r.text[:160]}"
                    if r.status_code == 503 and model == GEMINI_MODEL:
                        with _GEMINI_LOCK:
                            _GEMINI_503_STREAK += 1
                            if _GEMINI_503_STREAK >= 2 and GEMINI_FALLBACK_MODEL and not _GEMINI_USE_FALLBACK:
                                _GEMINI_USE_FALLBACK = True
                                print(f"  ⚠️  {GEMINI_MODEL} đang quá tải (HTTP 503) → tự chuyển sang {GEMINI_FALLBACK_MODEL}")
                                break  # chuyển ngay sang fallback model
                    wait = wait_base * (attempt + 1)
                    if label != "score":
                        print(f"  {label} ({model}) HTTP {r.status_code} — chờ {wait}s (lần {attempt+1}/{retries_per_model})...")
                    time.sleep(wait)
                    continue
                if r.status_code >= 400:
                    last_err = f"{model} HTTP {r.status_code}: {r.text[:160]}"
                r.raise_for_status()
                if model == GEMINI_MODEL:
                    with _GEMINI_LOCK:
                        _GEMINI_503_STREAK = 0
                return r.json()["candidates"][0]["content"]["parts"][0]["text"]
            except Exception as e:
                last_err = f"{model} {repr(e)}"
                time.sleep(2)
    raise RuntimeError(f"{label}: Gemini thất bại ({last_err})")

WEEKLY_CTCK_KEY = "_last_weekly_ctck_sent_at_"
WEEKLY_CTCK_CRON = "0 0 * * 0"  # 07:00 Chủ nhật giờ Việt Nam
WEEKLY_CTCK_LOOKBACK_DAYS = int(os.getenv("WEEKLY_CTCK_LOOKBACK_DAYS", "7"))
WEEKLY_CTCK_MAX_REPORTS = int(os.getenv("WEEKLY_CTCK_MAX_REPORTS", "30"))
WEEKLY_CTCK_REPORT_CHARS = int(os.getenv("WEEKLY_CTCK_REPORT_CHARS", "18000"))
WEEKLY_CTCK_VIETSTOCK_TYPES = {
    "Vĩ mô - Chiến lược thị trường",
    "Phân tích Ngành",
    "Báo cáo Chuyên đề",
    "Vietstock: Nghiên cứu - Phân tích",
}

HDR = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "vi,en;q=0.9",
    "Accept-Encoding": "gzip, deflate",
}

# ─── HTML fetch + parse ───────────────────────────────────────────────────────
def fetch(url: str) -> str | None:
    try:
        req = urllib.request.Request(url, headers=HDR)
        with urllib.request.urlopen(req, timeout=15) as r:
            data = r.read()
            if r.headers.get("Content-Encoding") == "gzip":
                data = gzip.decompress(data)
            return data.decode("utf-8", errors="ignore")
    except Exception:
        return None


_MAX_AGE_HOURS = 72   # chỉ lấy bài đăng trong vòng 72h (3 ngày) gần nhất


def _url_date_too_old(url: str) -> bool:
    """Pre-filter nhanh: nếu URL chứa YYYYMMDD và quá _MAX_AGE_HOURS → bỏ (không cần fetch)."""
    m = re.search(r'(20\d{2})(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])', url)
    if not m:
        return False   # URL không rõ ngày → không lọc
    try:
        pub = datetime(int(m.group(1)), int(m.group(2)), int(m.group(3)),
                       tzinfo=timezone.utc)
        age_h = (datetime.now(timezone.utc) - pub).total_seconds() / 3600
        return age_h > _MAX_AGE_HOURS
    except Exception:
        return False


class _Parser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.in_h1 = self.in_p = self.in_title = False
        self.h1_title = ""
        self.doc_title = ""
        self.og_title = ""
        self.content: list[str] = []
        self.description = ""
        self.pub_date = ""     # article:published_time nếu có

    def handle_starttag(self, tag, attrs):
        d = dict(attrs)
        cls = d.get("class", "").lower()
        if tag == "h1":
            self.in_h1 = True
        elif tag == "p" and any(k in cls for k in ("description", "sapo", "lead", "intro")):
            self.in_p = True
        elif tag == "p":
            self.in_p = True
        elif tag == "meta":
            prop = d.get("property", "") or d.get("name", "")
            if prop == "og:title" and not self.og_title:
                self.og_title = d.get("content", "")
            if prop in ("og:description", "description") and not self.description:
                self.description = d.get("content", "")
            # Lấy ngày đăng từ OpenGraph / standard meta
            if prop in ("article:published_time", "og:article:published_time",
                        "article:modified_time", "og:updated_time") and not self.pub_date:
                self.pub_date = d.get("content", "")
        elif tag == "title":
            self.in_title = True

    def handle_endtag(self, tag):
        if tag == "h1":  self.in_h1 = False
        if tag == "p":   self.in_p = False
        if tag == "title": self.in_title = False

    def handle_data(self, data):
        d = data.strip()
        if not d: return
        if self.in_h1 and not self.h1_title:    self.h1_title = d
        elif self.in_title and not self.doc_title: self.doc_title = d
        elif self.in_p: self.content.append(d)


def parse(url: str, html: str) -> dict:
    p = _Parser()
    try: p.feed(html)
    except Exception: pass
    body = " ".join(p.content)

    # Fallback: thử đọc datePublished từ JSON-LD nếu meta tag không có
    pub_date = p.pub_date
    if not pub_date:
        ld = re.search(r'"datePublished"\s*:\s*"([^"]+)"', html[:15000])
        if ld:
            pub_date = ld.group(1)

    title = p.h1_title or p.og_title or p.doc_title or ""
    title = re.sub(
        r"\s[-|]\s*(VnEconomy|CafeF|Báo Đầu Tư|Nhịp Cầu Đầu Tư|The Saigon Times|CNBC|Yahoo Finance|BBC News|BBC)\s*$",
        "", title, flags=re.I
    ).strip()

    # Loại bỏ thông báo boilerplate của Yahoo Finance nếu xuất hiện ở đầu body
    body = re.sub(r"^(?:Oops,\s+something\s+went\s+wrong\s*)+", "", body, flags=re.I).strip()

    return {
        "url": url,
        "title": title,
        "description": p.description or "",
        "word_count": len(body.split()),
        "content_first_500": body[:5000],
        "pub_date": pub_date,
        "has_numbers": bool(re.search(
            r"(\$|€|£)\s*\d|\d+([.,]\d+)?\s*(%|tỷ|triệu|nghìn|USD|VNĐ|VND|đồng|điểm|tấn|km|billion|million|trillion|thousand|percent|bps|points?|barrels?)",
            body, re.I
        )),
    }


# ─── Source collectors ────────────────────────────────────────────────────────
def collect_vneconomy() -> list[str]:
    html = fetch("https://vneconomy.vn/")
    if not html: return []
    raw: list[tuple[str, bool, bool]] = []
    for m in re.finditer(r'<a\b([^>]*?)href="([^"]*\.htm)"([^>]*)>', html, re.I):
        u = m.group(2)
        if u.startswith("https://vneconomy.vn"):
            u = u[len("https://vneconomy.vn"):]
        elif not u.startswith("/"):
            continue
        attrs = f"{m.group(1)} {m.group(3)}"
        before = html[max(0, m.start() - 100):m.start()].lower()
        is_story_context = (
            bool(re.search(r'class="[^"]*(responsive-image-link|link-layer-imt)', attrs, re.I))
            or "<h3" in before
        )
        raw.append((u, bool(re.search(r"\btitle=", attrs, re.I)), is_story_context))
    SKIP_PRE = ["/automotive/","/event/","/an-pham","/cafe-bds","/dang-cong-san",
                "/bau-cu","/diem-tin-","/photo","/video","/podcast","/emagazine"]
    SKIP_KW  = ["du-lich","am-thuc","giai-tri","the-thao","sac-dep","thoi-trang",
                "oto-xe-may","lifestyle","song-khoe","nha-dep","kham-chua-benh"]
    SKIP_SUF = re.compile(r"-(e|s)\d+\.htm$")
    out = []
    out_seen: set[str] = set()
    for u, has_title_attr, is_story_context in raw:
        if u in out_seen:
            continue
        if any(u.startswith(p) for p in SKIP_PRE): continue
        if any(kw in u for kw in SKIP_KW): continue
        if SKIP_SUF.search(u): continue
        # Homepage VnEconomy có nhiều bài dạng /slug.htm; nav/category thường không có title attr.
        if u.count("/") < 2 and not (has_title_attr and is_story_context): continue
        if len(u.rstrip("/").replace(".htm","").split("/")[-1].split("-")) < 5: continue
        out.append("https://vneconomy.vn" + u)
        out_seen.add(u)
    return out


def collect_cafef() -> list[str]:
    html = fetch("https://cafef.vn/")
    if not html: return []
    out: list[str] = []
    seen: set[str] = set()
    for u in re.findall(r'href="(/[^"]*-\d{8,}\.chn)"', html):
        full = "https://cafef.vn" + u
        if full not in seen:
            out.append(full)
            seen.add(full)
    SKIP = ["xon-xao","la-lung","ky-la","gay-soc","soc-","-nho-duoc","khien","phat-hien","tu-vong"]
    return [u for u in out if not any(k in u for k in SKIP)]


def collect_sgt() -> list[str]:
    html = fetch("https://thesaigontimes.vn/")
    if not html: return []
    out: list[str] = []
    seen: set[str] = set()
    for u in re.findall(r'href="(https://thesaigontimes\.vn/[a-z0-9\-]+/)"', html):
        if "/category/" in u: continue
        if len(u.rstrip("/").split("/")[-1].split("-")) < 5: continue
        if u not in seen:
            out.append(u)
            seen.add(u)
    return out


def collect_ncdt() -> list[str]:
    html = fetch("https://nhipcaudautu.vn/")
    if not html: return []
    out: list[str] = []
    seen: set[str] = set()
    # URL bài mới có dạng: /<category>/<slug>-<id>/  (id 6+ chữ số)
    for u in re.findall(r'href="(/[a-z][a-z0-9\-]+/[a-z0-9\-]+-\d{6,}/?)"', html):
        if not any(s in u for s in ["/tag/", "/category/", "/author/"]):
            full = "https://nhipcaudautu.vn" + u
            if full not in seen:
                out.append(full)
                seen.add(full)
    # Pattern cũ phòng khi vẫn còn .html
    for u in re.findall(r'href="(https://nhipcaudautu\.vn/[^"]+\.html?)"', html):
        if not any(s in u for s in ["/tag/", "/category/", "/author/"]):
            if u not in seen:
                out.append(u)
                seen.add(u)
    return out


def collect_bdt() -> list[str]:
    html = fetch("https://baodautu.vn/")
    if not html: return []
    out: list[str] = []
    seen: set[str] = set()
    skip = ["/tag/","/category/","/page/","/video.html","/rssMain.html","/multimedia.html"]
    for u in re.findall(r'href="(https://baodautu\.vn/[^"]+\.html?)"', html):
        if not any(s in u for s in skip) and u not in seen:
            out.append(u)
            seen.add(u)
    for u in re.findall(r'href="(/[a-z][^"]*\.html?)"', html):
        full = "https://baodautu.vn" + u
        if not any(s in u for s in skip) and full not in seen:
            out.append(full)
            seen.add(full)
    return out


def collect_bbw() -> list[str]:
    html = fetch("https://bbw.vn/")
    if not html: return []
    out: list[str] = []
    seen: set[str] = set()
    for u in re.findall(r'href="(https://bbw\.vn/[a-z0-9][a-z0-9\-]+-\d+\.html)"', html):
        if u not in seen:
            out.append(u)
            seen.add(u)
    for u in re.findall(r'href="(/[a-z0-9][a-z0-9\-]+-\d+\.html)"', html):
        full = "https://bbw.vn" + u
        if full not in seen:
            out.append(full)
            seen.add(full)
    return out


# ─── International full-text collectors (CNBC, Yahoo Finance, BBC Business) ───
_CNBC_RSS_FEEDS = [
    "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=20910258",  # Economy
    "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=10000664",  # Finance
    "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=100727362", # World
    "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=100003114", # Top News
]


def collect_cnbc() -> list[str]:
    """Lấy bài viết full-text từ official RSS feeds của CNBC (Economy, Finance, World, Top News)."""
    out: list[str] = []
    seen: set[str] = set()
    skip = ("/video/", "/pro/", "/select/", "/make-it/", "/live-updates/")
    for feed_url in _CNBC_RSS_FEEDS:
        xml = fetch(feed_url)
        if not xml:
            continue
        for u in re.findall(r"<link>(https://www\.cnbc\.com/20\d{2}/[^<]+\.html)</link>", xml):
            u = u.strip()
            if any(s in u for s in skip):
                continue
            if u not in seen:
                out.append(u)
                seen.add(u)
    return out


def collect_yahoo_finance() -> list[str]:
    """Lấy bài viết full-text từ Yahoo Finance (bao gồm nhiều bài Reuters/AP/Bloomberg syndication)."""
    pages = [
        "https://finance.yahoo.com/economy/",
        "https://finance.yahoo.com/topic/latest-news/",
    ]
    out: list[str] = []
    seen: set[str] = set()
    skip = (
        "/personal-finance/", "sign-up-for-yahoo", "/video/", "/live/",
        "/calendar/", "/research/", "/compare/", "best-cd-rates",
        "best-balance-transfer", "best-online-banks", "best-free-checking",
    )
    for page_url in pages:
        html = fetch(page_url)
        if not html:
            continue
        for u in re.findall(r'href="(https://finance\.yahoo\.com/[^"]+\.html)"', html):
            if any(s in u for s in skip):
                continue
            # Chỉ giữ chuyên mục kinh tế / thị trường / năng lượng / tin tức
            if not any(seg in u for seg in ("/economy/", "/markets/", "/news/", "/energy/")):
                continue
            if u not in seen:
                out.append(u)
                seen.add(u)
    return out


def collect_bbc_business() -> list[str]:
    """Lấy bài viết full-text từ official RSS của BBC Business."""
    xml = fetch("https://feeds.bbci.co.uk/news/business/rss.xml")
    if not xml:
        return []
    out: list[str] = []
    seen: set[str] = set()
    for u in re.findall(r"<link>(https://www\.bbc\.(?:co\.uk|com)/news/articles/[^<]+)</link>", xml):
        clean = u.split("?")[0].strip()
        if any(s in clean for s in ("/videos/", "/live/")):
            continue
        if clean not in seen:
            out.append(clean)
            seen.add(clean)
    return out


# ─── Investing.com via official RSS (headline-only vì trang chi tiết chặn HTTP 403) ───
_INVESTING_RSS_FEEDS = [
    "https://www.investing.com/rss/news_14.rss",  # Economy
    "https://www.investing.com/rss/news_25.rss",  # Stock Market
]
_INVESTING_PER_FEED = 5
_INVESTING_MAX_AGE_HOURS = 24


def collect_investing_rss() -> list[dict]:
    """Lấy headlines kinh tế/thị trường từ Investing.com official RSS feeds."""
    seen: set[str] = set()
    articles: list[dict] = []
    for feed_url in _INVESTING_RSS_FEEDS:
        xml = fetch(feed_url)
        if not xml:
            continue
        feed_count = 0
        for item in re.findall(r"<item>(.*?)</item>", xml, re.DOTALL):
            if feed_count >= _INVESTING_PER_FEED:
                break
            tm = re.search(r"<title><!\[CDATA\[(.*?)\]\]></title>", item) or \
                 re.search(r"<title>(.*?)</title>", item)
            lm = re.search(r"<link>(https?://[^<]+)</link>", item)
            pm = re.search(r"<pubDate>(.*?)</pubDate>", item)
            if not (tm and lm):
                continue
            url = lm.group(1).strip()
            if url in seen:
                continue
            seen.add(url)
            title = re.sub(r"<!\[CDATA\[|\]\]>", "", tm.group(1)).strip()
            pub = pm.group(1).strip() if pm else ""
            if pub:
                try:
                    pub_dt = datetime.strptime(pub, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
                    age_h = (datetime.now(timezone.utc) - pub_dt).total_seconds() / 3600
                    if age_h > _INVESTING_MAX_AGE_HOURS:
                        continue
                except Exception:
                    pass
            articles.append({"title": title, "description": "", "url": url, "pub_date": pub})
            feed_count += 1
    return articles


# ─── Tier 2: fetch + filter ────────────────────────────────────────────────────
# ─── Bloomberg via official RSS feeds ────────────────────────────────────────
_BLOOMBERG_RSS_FEEDS = [
    "https://feeds.bloomberg.com/markets/news.rss",
    "https://feeds.bloomberg.com/economics/news.rss",
    "https://feeds.bloomberg.com/politics/news.rss",
    "https://feeds.bloomberg.com/bview/news.rss",      # Bloomberg Opinion
]
_BLOOMBERG_MAX_AGE_HOURS = 24   # chỉ lấy Bloomberg trong 24h — giảm Gemini calls
_BLOOMBERG_PER_FEED      = 5    # lấy tối đa 5 bài mới nhất mỗi feed (feed đã sorted mới→cũ)
_BLOOMBERG_SCORE_PROMPT = """Chấm điểm bài báo Bloomberg cho nhà đầu tư chứng khoán Việt Nam.
TIÊU ĐỀ: {title}
MÔ TẢ: {desc}

Chấm 0-3 mỗi tiêu chí:
- insight: góc nhìn sâu/khác biệt(3)|có phân tích(2)|tin thông thường(1)|hời hợt(0)
- human_relevance: kinh tế/vĩ mô/chính trị/triết học/tâm lý/giáo dục/xã hội/văn hóa có chiều sâu(3)|tác động đời sống hoặc tư duy đầu tư(2)|thị trường thuần túy(1)|nhiễu(0)
- timeless_value: đáng đọc sau nhiều ngày(3)|còn giá trị ngắn hạn(2)|chỉ cập nhật tức thời(1)|không đáng lưu(0)

Ưu tiên bài có góc nhìn về kinh tế/vĩ mô, chính trị, triết học đời sống, tâm lý học,
giáo dục/nuôi dạy con, văn hóa, xã hội, AI và tương lai con người. Bài kinh tế được điểm cao
nếu giúp hiểu chu kỳ, chính sách, hành vi con người, cấu trúc xã hội hoặc xu hướng dài hạn.
Hạ điểm các bài chỉ nói biến động giá, earnings, giao dịch ngắn hạn, hoặc tin thị trường không có chiều sâu.

CHỈ trả về JSON:
{{"insight":N,"human_relevance":N,"timeless_value":N,"topic":"Kinh tế|Vĩ mô|Chính trị|Triết học|Tâm lý|Giáo dục|Văn hóa|Xã hội|AI|Thị trường|Khác","summary":"1 câu tóm tắt tiếng Việt, nhấn vào góc nhìn đáng đọc"}}"""


def collect_bloomberg() -> list[dict]:
    """Lấy Bloomberg headlines qua official RSS feeds — trả về link bloomberg.com thật."""
    from email.utils import parsedate_to_datetime
    seen: set[str] = set()
    articles: list[dict] = []

    for feed_url in _BLOOMBERG_RSS_FEEDS:
        xml = fetch(feed_url)
        if not xml:
            continue
        feed_count = 0
        for item in re.findall(r"<item>(.*?)</item>", xml, re.DOTALL):
            if feed_count >= _BLOOMBERG_PER_FEED:
                break
            tm = re.search(r"<title><!\[CDATA\[(.*?)\]\]></title>", item) or \
                 re.search(r"<title>(.*?)</title>", item)
            dm = re.search(r"<description><!\[CDATA\[(.*?)\]\]></description>", item) or \
                 re.search(r"<description>(.*?)</description>", item)
            lm = re.search(r"<link>(https?://[^<]+)</link>", item) or \
                 re.search(r"<guid[^>]*>(https?://[^<]+)</guid>", item)
            pm = re.search(r"<pubDate>(.*?)</pubDate>", item)

            if not (tm and lm):
                continue
            url = lm.group(1).strip()
            if url in seen:
                continue
            # Bỏ video clips — chỉ lấy bài viết
            if "/news/videos/" in url:
                continue
            seen.add(url)

            title = re.sub(r"<!\[CDATA\[|\]\]>", "", tm.group(1)).strip()
            desc  = re.sub(r"<[^>]+>", "", dm.group(1)).strip() if dm else ""
            desc  = re.sub(r"<!\[CDATA\[|\]\]>", "", desc).strip()
            pub   = pm.group(1).strip() if pm else ""

            # Lọc bài quá cũ
            if pub:
                try:
                    pub_dt = parsedate_to_datetime(pub)
                    age_h = (datetime.now(timezone.utc) - pub_dt.astimezone(timezone.utc)).total_seconds() / 3600
                    if age_h > _BLOOMBERG_MAX_AGE_HOURS:
                        continue
                except Exception:
                    pass

            articles.append({"title": title, "description": desc, "url": url, "pub_date": pub})
            feed_count += 1
    return articles




def collect_project_syndicate() -> list[dict]:
    """Lấy 3-5 bài nổi bật từ homepage Project Syndicate (section đầu tiên — editorial picks).
    Dùng og:description làm description cho Gemini scoring (PS paywall chặn sau đoạn đầu)."""
    PS_BASE = "https://www.project-syndicate.org"
    html_home = fetch(PS_BASE)
    if not html_home:
        return []

    # Lấy tất cả link /commentary/ theo thứ tự xuất hiện trên homepage (editorial picks đầu tiên)
    seen_slugs: set[str] = set()
    ordered_paths: list[str] = []
    for path in re.findall(r'href="(/commentary/[a-z0-9][a-z0-9\-]*(?:/[a-z]{2})?)"', html_home):
        # Chuẩn hoá: bỏ phần /en hoặc /vi ở cuối nếu có
        slug = re.sub(r"/[a-z]{2}$", "", path)
        if slug not in seen_slugs:
            seen_slugs.add(slug)
            ordered_paths.append(slug)
        if len(ordered_paths) >= 5:
            break

    articles: list[dict] = []
    for path in ordered_paths:
        url = PS_BASE + path
        html_art = fetch(url)
        if not html_art:
            continue

        # Lấy tiêu đề từ <title> hoặc <h1>
        title = ""
        m_title = re.search(r'<meta property="og:title"[^>]+content="([^"]+)"', html_art)
        if m_title:
            title = m_title.group(1).strip()
        if not title:
            m_h1 = re.search(r"<h1[^>]*>(.*?)</h1>", html_art, re.DOTALL)
            if m_h1:
                title = re.sub(r"<[^>]+>", "", m_h1.group(1)).strip()
        if not title:
            m_t = re.search(r"<title[^>]*>([^<]+)</title>", html_art)
            if m_t:
                title = m_t.group(1).split("|")[0].strip()
        if not title:
            continue

        # Lấy description từ og:description (intro paragraph — đủ cho Gemini scoring)
        desc = ""
        m_desc = re.search(r'<meta property="og:description"[^>]+content="([^"]+)"', html_art)
        if m_desc:
            desc = m_desc.group(1).strip()

        # Lấy ngày đăng từ meta
        pub = ""
        m_pub = re.search(r'"datePublished"\s*:\s*"([^"]+)"', html_art[:15000])
        if m_pub:
            pub = m_pub.group(1)

        articles.append({
            "title": title,
            "description": desc,
            "url": url,
            "pub_date": pub,
        })

    return articles


def score_bloomberg(art: dict) -> dict | None:
    """Score Bloomberg/Project Syndicate article dựa trên title + description."""
    prompt = _BLOOMBERG_SCORE_PROMPT.format(
        title=art["title"], desc=art["description"][:300]
    )
    payload = {"contents": [{"parts": [{"text": prompt}]}],
               "generationConfig": {"temperature": 0.1, "maxOutputTokens": 250}}
    try:
        text = _gemini_generate(payload, timeout=25, label="score", retries_per_model=2, wait_base=10)
        text = re.sub(r"```(?:json)?", "", text).replace("```", "").strip()
        m = re.search(r"\{.*\}", text, re.DOTALL)
        if m:
            s = json.loads(m.group())
            s["total"] = sum(s.get(k, 0) for k in ("insight", "human_relevance", "timeless_value"))
            return s
    except Exception:
        pass
    return None



def _parse_pub_age_hours(pub_date: str) -> float | None:
    """Tính số giờ kể từ khi bài đăng. Trả None nếu không parse được."""
    if not pub_date:
        return None
    try:
        dt = datetime.fromisoformat(pub_date.replace("Z", "+00:00"))
        return (datetime.now(timezone.utc) - dt.astimezone(timezone.utc)).total_seconds() / 3600
    except Exception:
        return None


def process(src: str, url: str) -> dict | None:
    # Lớp 1: URL pre-filter — không cần fetch nếu URL chứa YYYYMMDD quá cũ
    if _url_date_too_old(url):
        return None

    html = fetch(url)
    if not html: return None
    if src == "BBW":
        title_m = re.search(r'<title[^>]*>([^<]+)</title>', html[:5000])
        idx = html.find('id="article-detail"')
        if idx > 0:
            html = html[idx:]
            if title_m:
                html = f'<h1>{title_m.group(1)}</h1>' + html
    art = parse(url, html)
    art["source"] = src
    if src == "VnEconomy" and url.replace("https://vneconomy.vn", "").count("/") < 2 and not art.get("pub_date"):
        return None
    if art["word_count"] < 300: return None
    if not art["has_numbers"]: return None
    if not art["title"]: return None
    if re.search(r"(\?|sốc|kinh hoàng|bất ngờ|gây chú ý)", art["title"], re.I): return None
    # Loại trang category/tag (title kết thúc bằng "- VnEconomy", "| CafeF"...)
    if re.search(r"\s[-|]\s*(VnEconomy|CafeF|Báo Đầu Tư|Nhịp Cầu Đầu Tư|The Saigon Times)\s*$",
                 art["title"], re.I):
        return None

    # Lớp 2: Meta date filter — dùng article:published_time nếu có
    age_h = _parse_pub_age_hours(art.get("pub_date", ""))
    if age_h is not None and age_h > _MAX_AGE_HOURS:
        return None   # bài cũ hơn 72h → bỏ

    return art


# ─── Tier 3: Gemini score ─────────────────────────────────────────────────────
SCORE_PROMPT = """Chấm điểm bài báo cho nhà đầu tư chứng khoán Việt Nam.
TIÊU ĐỀ: {title}
NỘI DUNG: {content}

Chấm 0-3 mỗi tiêu chí:
- depth: phân tích sâu(3)|tổng hợp(2)|tin nhanh(1)|PR(0)
- impact: vĩ mô lớn(3)|ngành(2)|doanh nghiệp lớn(1)|nhỏ(0)
- novelty: insight mới(3)|góc nhìn mới(2)|số liệu(1)|re-up(0)
- actionable: thúc đẩy quyết định đầu tư(3)|có ích(2)|tham khảo(1)|giải trí(0)

CHỈ trả về JSON:
{{"depth":N,"impact":N,"novelty":N,"actionable":N,"topic":"Vĩ mô VN|Vĩ mô TG|Chính sách|Ngành|Doanh nghiệp|Thị trường|Khác","mood":"tích cực|cảnh báo|trung lập","summary":"1 câu tóm tắt tiếng Việt"}}"""


def score(art: dict) -> dict | None:
    prompt = SCORE_PROMPT.format(title=art["title"], content=art["content_first_500"])
    payload = {"contents": [{"parts": [{"text": prompt}]}],
               "generationConfig": {"temperature": 0.1, "maxOutputTokens": 450}}
    last_error = ""
    try:
        text = _gemini_generate(payload, timeout=25, label="score", retries_per_model=2, wait_base=10)
        text = re.sub(r"```(?:json)?", "", text).replace("```", "").strip()
        m = re.search(r"\{.*\}", text, re.DOTALL)
        if m:
            s = json.loads(m.group())
            s["total"] = sum(s.get(k, 0) for k in ("depth", "impact", "novelty", "actionable"))
            return s
        last_error = f"không parse được JSON: {text[:180]}"
    except Exception as e:
        last_error = str(e)[:220]
    print(f"  ⚠️  Score fail: {art.get('source', '?')} | {art.get('title', '')[:90]} | {last_error}")
    return None


# ─── Build digest ─────────────────────────────────────────────────────────────
def fetch_full_text(url: str) -> str:
    html = fetch(url)
    if not html: return ""
    if "bbw.vn" in url:
        idx = html.find('id="article-detail"')
        if idx > 0: html = html[idx:]
    p = _Parser()
    try:
        p.feed(html)
    except Exception:
        pass
    text = re.sub(r"\s+", " ", " ".join(p.content)).strip()
    text = re.sub(r"^(?:Oops,\s+something\s+went\s+wrong\s*)+", "", text, flags=re.I).strip()
    if not text:
        paras = re.findall(r"<p[^>]*>([^<]{40,})</p>", html)
        text = re.sub(r"\s+", " ", " ".join(paras)).strip()
    return text[:2000]


def build_digest(articles: list[dict]) -> str:
    # Lưu map index → url để thay thế sau (Gemini KHÔNG tự chọn URL nữa)
    url_map = {i: a["url"] for i, a in enumerate(articles, 1)}

    articles_text = ""
    for i, a in enumerate(articles, 1):
        content = (a.get("content_first_500") or "")[:2000] or fetch_full_text(a["url"])
        articles_text += (
            f"--- BÀI {i} ---\n"
            f"Tiêu đề: {a['title']}\n"
            f"Nguồn: {a['source']} | Chủ đề: {a['score']['topic']} | Mood: {a['score']['mood']}\n"
            f"Nội dung: {content}\n\n"
        )
    today = now_vn().strftime("%d/%m/%Y")
    prompt = f"""Bạn là chuyên gia phân tích đầu tư chứng khoán Việt Nam.
Dưới đây là nội dung {len(articles)} bài báo chất lượng cao ngày {today}:

{articles_text}

Viết BẢN TIN chi tiết theo CHÍNH XÁC định dạng dưới đây.

QUY TẮC ĐỊNH DẠNG (BẮT BUỘC TUÂN THỦ):
1. CHỈ dùng **dấu sao đôi** để in đậm (KHÔNG dùng dấu sao đơn).
2. KHÔNG dùng dấu * làm bullet. Dùng dấu gạch ngang "- " hoặc số thứ tự "1. ".
3. In đậm BẰNG ** TẤT CẢ con số/dữ liệu định lượng:
   - Phần trăm: **38,2%**, **+15,7%**, **-2,3%**, **YoY +12%**
   - Số tiền/quy mô: **2.500 tỷ đồng**, **150 triệu USD**
   - Lãi suất: **8,38%/năm**
   - Chỉ số: **VN-Index 1.250 điểm**, **VN30**, **NIM 3,2%**, **ROE 18%**
   - Mọi số liệu khác có ý nghĩa thị trường
4. Tiêu đề mỗi tin: dùng **...** in đậm.
5. Sau MỖI tin (dưới đoạn nội dung), thêm DÒNG RIÊNG chính xác:
   {{{{LINK_N}}}}  ← thay N bằng số thứ tự bài (1, 2, 3...). Ví dụ bài 1 → {{{{LINK_1}}}}, bài 2 → {{{{LINK_2}}}}
   TUYỆT ĐỐI không tự điền URL, chỉ đặt đúng marker {{{{LINK_N}}}}.
6. Mỗi tin 4-6 câu, trích số liệu/tên chuyên gia/dữ kiện cụ thể.
7. Không bỏ sót bài nào.

CẤU TRÚC OUTPUT:

📊 **BẢN TIN THỊ TRƯỜNG — {today}**

🇻🇳 **KINH TẾ VIỆT NAM**

**[Tiêu đề bài 1]**
[4-6 câu nội dung, BOLD mọi số liệu]
{{{{LINK_1}}}}

**[Tiêu đề bài 2]**
[...]
{{{{LINK_2}}}}

🌍 **VĨ MÔ THẾ GIỚI**

[Format tương tự nếu có bài quốc tế]

⚠️ **RỦI RO CẦN THEO DÕI**

1. **[Tiêu đề rủi ro 1]:** [Mô tả có số liệu BOLD]
2. **[Tiêu đề rủi ro 2]:** [Mô tả có số liệu BOLD]
3. **[Tiêu đề rủi ro 3]:** [Mô tả có số liệu BOLD]

💡 **GỢI Ý NGÀNH/CỔ PHIẾU**

- **[Tên ngành/cổ phiếu]:** [Lý do cụ thể từ tin trên, có số liệu BOLD]
- **[Tên ngành/cổ phiếu]:** [...]
- **[Tên ngành/cổ phiếu]:** [...]"""

    payload = {"contents": [{"parts": [{"text": prompt}]}],
               "generationConfig": {"temperature": 0.3, "maxOutputTokens": 4000}}

    try:
        text = _gemini_generate(payload, timeout=90, label="build_digest", retries_per_model=3, wait_base=20)
    except Exception as e:
        print(f"  ⚠️  {e} → dùng bản tin rút gọn từ các bài top")
        return build_fallback_digest(articles, MIN_SCORE)

    # Thay thế marker {{LINK_N}} bằng URL đúng của bài N
    # (Gemini chỉ đặt marker, không tự chọn URL → tránh gắn nhầm link)
    for i, article_url in url_map.items():
        text = text.replace(f"{{{{LINK_{i}}}}}", f"[đọc thêm]({article_url})")
    # Dọn marker còn sót (phòng khi Gemini bỏ sót)
    text = re.sub(r"\{\{LINK_\d+\}\}", "", text)

    # Xóa link [đọc thêm] bị Gemini đặt lạc vào phần ⚠️ Rủi ro / 💡 Gợi ý
    # (2 section này không có bài riêng lẻ — link orphan ở đây là lỗi Gemini)
    risk_pos = -1
    for marker in ["⚠️", "⚠"]:
        idx = text.find(marker)
        if idx != -1:
            risk_pos = idx
            break
    if risk_pos != -1:
        before = text[:risk_pos]
        after  = re.sub(r'\[đọc thêm\]\([^)]+\)\n?', '', text[risk_pos:])
        text   = before + after

    return text


def build_fallback_digest(articles: list[dict], score_label: int) -> str:
    """Tao email gon khi khong co bai dat nguong chinh nhung van co bai kha."""
    today = now_vn().strftime("%d/%m/%Y")
    lines = [
        f"📊 **BẢN TIN RÚT GỌN — {today}**",
        "",
        f"Hôm nay chưa có bài nào đạt ngưỡng **{MIN_SCORE}** điểm, nhưng có {len(articles)} bài điểm **{score_label}** đáng tham khảo:",
        "",
    ]
    for a in articles:
        score_data = a.get("score", {})
        topic = score_data.get("topic", "Khác")
        mood = score_data.get("mood", "trung lập")
        summary = score_data.get("summary", "").strip()
        lines.extend([
            f"**{a['title']}**",
            f"Nguồn: {a['source']} | Chủ đề: {topic} | Mood: {mood}",
            summary,
            f"[đọc thêm]({a['url']})",
            "",
        ])
    return "\n".join(lines).strip()


INSIGHT_KEY = "_last_insight_sent_at_"
INSIGHT_LOOKBACK_HOURS = 24
INSIGHT_MAX_ARTICLES = 60
INSIGHT_ARTICLE_CHARS = 4000
INSIGHT_MORNING_START_HOUR = 6
INSIGHT_MORNING_END_HOUR = 8


def should_send_insight(sent: dict) -> bool:
    now = now_vn()
    if not (INSIGHT_MORNING_START_HOUR <= now.hour < INSIGHT_MORNING_END_HOUR):
        return False

    last = sent.get(INSIGHT_KEY)
    if not isinstance(last, (int, float)):
        return True
    last_dt = datetime.fromtimestamp(last, VN_TZ)
    return last_dt.date() != now.date()


def collect_recent_articles_for_insight(sent: dict, current_articles: list[dict]) -> list[dict]:
    cutoff = time.time() - INSIGHT_LOOKBACK_HOURS * 3600
    articles: list[dict] = []
    seen: set[str] = set()

    for art in current_articles:
        url = art.get("url")
        if not url or url in seen:
            continue
        seen.add(url)
        articles.append(art)

    recent_urls = [
        (ts, url)
        for url, ts in sent.items()
        if not url.startswith("_") and isinstance(ts, (int, float)) and ts >= cutoff and url not in seen
    ]
    recent_urls.sort(reverse=True)

    for _, url in recent_urls:
        if len(articles) >= INSIGHT_MAX_ARTICLES:
            break
        html = fetch(url)
        if not html:
            continue
        art = parse(url, html)
        if not art.get("title"):
            continue
        source = re.sub(r"^https?://(?:www\.)?", "", url).split("/")[0]
        art["source"] = source
        articles.append(art)
        seen.add(url)
    return articles[:INSIGHT_MAX_ARTICLES]


def build_insight_section(articles: list[dict]) -> str:
    if len(articles) < 8:
        return ""

    url_map = {i: a["url"] for i, a in enumerate(articles, 1)}
    article_lines = []
    for i, a in enumerate(articles, 1):
        text = " ".join((a.get("content_first_500") or a.get("description") or "").split())[:INSIGHT_ARTICLE_CHARS]
        article_lines.append(
            f"[{i}] {a.get('title', '').strip()}\n"
            f"Nguồn: {a.get('source', '')}\n"
            f"Tóm lược: {a.get('description', '').strip()}\n"
            f"Nội dung đầu: {text}"
        )

    prompt = f"""Bạn là người viết mục insight xuyên tin cho một bản tin kinh tế/chính trị/xã hội.
Dưới đây là {len(articles)} bài đã xuất hiện trong 24 giờ gần nhất:

{chr(10).join(article_lines)}

Nhiệm vụ: tìm các pattern sâu nối nhiều bài lại với nhau, viết ngắn gọn, trực diện, giống phong cách:
"Insight thú vị nhất: các tin không rời rạc như ..., mà đang cùng kể một câu chuyện: ..."

QUY TẮC BẮT BUỘC:
1. Không tóm tắt từng bài riêng lẻ.
2. Mỗi insight phải nối ít nhất 2 bài.
3. Viết 1 luận điểm lớn mở đầu, sau đó 4 insight ngắn.
4. Mỗi insight gồm: tiêu đề ngắn, 1 đoạn giải thích 2-3 câu, rồi dòng "Insight: ..." thật sắc.
5. Không khuyến nghị mua/bán cổ phiếu.
6. Không dùng ngôn ngữ chung chung như "cần theo dõi sát".
7. Khi dẫn nguồn, chỉ dùng marker {{{{LINK_N}}}} tương ứng số bài trong danh sách. Không tự viết URL.

FORMAT OUTPUT:

🧭 **GÓC NHÌN 24H**

Insight thú vị nhất: [1-2 câu luận điểm lớn].

**[Tiêu đề insight 1]**
[2-3 câu nối các bài.]
Insight: [1 câu chốt mới mẻ].
Nguồn: {{{{LINK_1}}}}, {{{{LINK_2}}}}

**[Tiêu đề insight 2]**
...
"""

    payload = {"contents": [{"parts": [{"text": prompt}]}],
               "generationConfig": {"temperature": 0.35, "maxOutputTokens": 1800}}

    text = _gemini_generate(payload, timeout=90, label="insight", retries_per_model=3, wait_base=20)
    for i, article_url in url_map.items():
        text = text.replace(f"{{{{LINK_{i}}}}}", f"[nguồn {i}]({article_url})")
    text = re.sub(r"\{\{LINK_\d+\}\}", "", text)
    return "\n\n" + text.strip()


# ─── Weekly CTCK report digest ─────────────────────────────────────────────────
def _github_event_schedule() -> str:
    path = os.getenv("GITHUB_EVENT_PATH", "")
    if not path:
        return ""
    try:
        with open(path, encoding="utf-8") as f:
            return str(json.load(f).get("schedule") or "")
    except Exception:
        return ""


def should_run_weekly_ctck(sent: dict) -> bool:
    if os.getenv("FORCE_WEEKLY_CTCK", "").strip() == "1":
        return True
    if _github_event_schedule() != WEEKLY_CTCK_CRON:
        return False

    last = sent.get(WEEKLY_CTCK_KEY)
    if not isinstance(last, (int, float)):
        return True
    last_dt = datetime.fromtimestamp(last, VN_TZ)
    return last_dt.date() != now_vn().date()


def _parse_vietstock_date(value: str) -> datetime | None:
    for fmt in ("%d/%m/%Y", "%d/%m/%Y %H:%M:%S"):
        try:
            return datetime.strptime(value or "", fmt)
        except Exception:
            pass
    return None


def _parse_iso_date(value: str) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except Exception:
        return None


def _ctck_report_bucket(report: dict) -> str:
    typ = report.get("type", "")
    title = report.get("title", "")
    if typ == "Phân tích Ngành":
        return "sector"
    if typ == "Vĩ mô - Chiến lược thị trường":
        return "macro"
    if re.search(r"ngành|bất động sản|nhà ở xã hội|khu công nghiệp|khu chế xuất|dệt may", title, re.I):
        return "sector"
    return "macro"


def collect_vietstock_ctck_reports(days: int = WEEKLY_CTCK_LOOKBACK_DAYS) -> list[dict]:
    cutoff = now_vn().replace(tzinfo=None) - timedelta(days=days)
    selected: list[dict] = []
    seen: set[str] = set()

    for page in range(1, 9):
        url = f"https://edocs.vietstock.vn/Home/Report_ReportAll_Paging?xml=&pageIndex={page}&pageSize=100"
        r = requests.post(
            url,
            json={},
            timeout=25,
            headers={"User-Agent": HDR["User-Agent"], "Content-Type": "application/json"},
        )
        r.raise_for_status()
        rows = r.json().get("Data", [])
        if not rows:
            break

        page_has_recent = False
        for row in rows:
            dt = _parse_vietstock_date(row.get("ReleaseDate", ""))
            if not dt:
                continue
            if dt < cutoff:
                continue
            page_has_recent = True

            typ = row.get("ReportTypeName", "")
            title = row.get("Title", "").strip()
            if typ not in WEEKLY_CTCK_VIETSTOCK_TYPES:
                continue
            if typ == "Vietstock: Nghiên cứu - Phân tích" and "technical view" in title.lower():
                continue

            report_id = str(row.get("ReportID") or row.get("Url") or title)
            if report_id in seen:
                continue
            seen.add(report_id)

            report = {
                "source": row.get("SourceName", "VietStock"),
                "origin": "VietStock",
                "date": row.get("ReleaseDate", ""),
                "type": typ,
                "symbol": row.get("StockCode", ""),
                "title": title,
                "summary": row.get("Content", "").strip(),
                "url": row.get("Url", ""),
            }
            report["bucket"] = _ctck_report_bucket(report)
            selected.append(report)

        if not page_has_recent and page > 1:
            break

    selected.sort(key=lambda x: _parse_vietstock_date(x.get("date", "")) or datetime.min, reverse=True)
    return selected[:WEEKLY_CTCK_MAX_REPORTS]


_CAFEF_FALLBACK_SYMBOLS = [
    "ACB", "BID", "CTG", "TCB", "VCB", "MBB", "HDB", "STB", "VPB",
    "HPG", "HSG", "NKG", "GMD", "HAH", "IDC", "KBC", "VGC", "PHR",
    "MWG", "FRT", "MSN", "PNJ", "DGW", "VHC", "ANV", "QNS", "DGC",
    "DCM", "DPM", "GAS", "POW", "PLX", "VJC", "FPT", "TNG", "MSH",
    "VRE", "KDH", "NLG", "DXG", "SSI", "VND", "HCM", "VCI", "BSR",
    "PVD", "PVS", "HHV", "LCG", "REE", "GEX", "BMP", "NTP", "TLG",
]


def collect_cafef_ctck_fallback(days: int = WEEKLY_CTCK_LOOKBACK_DAYS) -> list[dict]:
    cutoff = datetime.utcnow() - timedelta(days=days)
    out: list[dict] = []
    seen: set[str] = set()

    for symbol in _CAFEF_FALLBACK_SYMBOLS:
        try:
            r = requests.get(
                "https://apiweb.cafef.vn/api/v1/StockPrice/AnalysisReport",
                params={"symbol": symbol},
                timeout=15,
                headers={"User-Agent": HDR["User-Agent"]},
            )
            if r.status_code != 200:
                continue
            rows = r.json().get("value") or []
        except Exception:
            continue

        for row in rows:
            dt = _parse_iso_date(row.get("dateDeploy", ""))
            if not dt or dt < cutoff:
                continue
            report_type = row.get("reportType", "")
            title = row.get("title", "").strip()
            if "Báo cáo Ngành" not in report_type and not re.search(r"báo cáo ngành", title, re.I):
                continue
            key = str(row.get("id") or f"{symbol}:{title}")
            if key in seen:
                continue
            seen.add(key)

            file_name = row.get("fileName") or ""
            pdf_url = ""
            if file_name:
                pdf_url = "https://cafefnew.mediacdn.vn/Images/Uploaded/DuLieuDownload/PhanTichBaoCao/" + file_name
            report = {
                "source": row.get("resourceName", "CafeF"),
                "origin": "CafeF",
                "date": dt.strftime("%d/%m/%Y"),
                "type": report_type or "Báo cáo Ngành",
                "symbol": row.get("symbol", symbol),
                "title": title,
                "summary": row.get("body", "").strip(),
                "url": pdf_url or row.get("resourceLink", ""),
                "bucket": "sector",
            }
            out.append(report)

    out.sort(key=lambda x: _parse_vietstock_date(x.get("date", "")) or datetime.min, reverse=True)
    return out[:WEEKLY_CTCK_MAX_REPORTS]


def extract_pdf_text(url: str) -> str:
    if not url:
        return ""
    candidates = [url]
    if url.startswith("http://"):
        candidates.insert(0, "https://" + url[len("http://"):])

    for candidate in candidates:
        try:
            r = requests.get(candidate, timeout=45, headers={"User-Agent": HDR["User-Agent"]})
            if r.status_code >= 400:
                continue
            reader = PdfReader(io.BytesIO(r.content))
            parts = []
            for page in reader.pages:
                try:
                    parts.append(page.extract_text() or "")
                except Exception:
                    parts.append("")
            text = re.sub(r"\s+", " ", " ".join(parts)).strip()
            return text
        except Exception:
            continue
    return ""


def enrich_ctck_reports_with_text(reports: list[dict]) -> list[dict]:
    enriched: list[dict] = []
    with ThreadPoolExecutor(max_workers=5) as ex:
        futs = {ex.submit(extract_pdf_text, r.get("url", "")): r for r in reports}
        for f in as_completed(futs):
            report = futs[f]
            try:
                text = f.result()
            except Exception:
                text = ""
            report["text"] = text[:WEEKLY_CTCK_REPORT_CHARS] if text else report.get("summary", "")
            report["text_chars"] = len(text)
            if report.get("text"):
                enriched.append(report)
    enriched.sort(key=lambda x: _parse_vietstock_date(x.get("date", "")) or datetime.min, reverse=True)
    return enriched


def _ctck_report_blocks(reports: list[dict]) -> str:
    blocks = []
    for i, r in enumerate(reports, 1):
        blocks.append(
            f"--- REPORT {i} ---\n"
            f"Nguồn: {r.get('source')} ({r.get('origin')})\n"
            f"Ngày: {r.get('date')}\n"
            f"Loại: {r.get('type')}\n"
            f"Tiêu đề: {r.get('title')}\n"
            f"Tóm tắt metadata: {r.get('summary')}\n"
            f"Nội dung PDF: {r.get('text', '')}\n"
        )
    return "\n".join(blocks)


def gemini_text(prompt: str, max_output_tokens: int, label: str, temperature: float = 0.25) -> str:
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": temperature, "maxOutputTokens": max_output_tokens},
    }
    return _gemini_generate(payload, timeout=180, label=label, retries_per_model=3, wait_base=20).strip()


def build_ctck_macro_section(reports: list[dict]) -> str:
    if not reports:
        return ""
    prompt = f"""Bạn là chuyên gia chiến lược thị trường chứng khoán Việt Nam.
Dưới đây là các báo cáo CTCK vĩ mô/chiến lược/chuyên đề trong {WEEKLY_CTCK_LOOKBACK_DAYS} ngày gần nhất.

{_ctck_report_blocks(reports)}

Viết phần **I. THỊ TRƯỜNG - VĨ MÔ** cho bản tin cuối tuần, dài và đủ luận điểm.

YÊU CẦU:
- Không tóm tắt từng báo cáo; hãy tổng hợp thành một mạch logic.
- Dùng tiếng Việt, giọng phân tích trực diện cho nhà đầu tư cá nhân.
- BOLD mọi số liệu quan trọng bằng **...**.
- Không khuyến nghị mua/bán cụ thể.
- Viết 6 mục, mỗi mục 2-4 đoạn ngắn:
  1. Thị trường: định giá, VN-Index, thanh khoản, dòng tiền.
  2. Tăng trưởng kinh tế: sản xuất, PMI/IIP, FDI, bán lẻ, du lịch.
  3. Nhập siêu và chuỗi cung ứng: mặt tích cực và rủi ro.
  4. Lạm phát - tỷ giá - thanh khoản: CPI, lãi suất, NHNN, tín dụng/huy động.
  5. Đầu tư công và chính sách: vì sao trở thành trụ đỡ khi tiền tệ bị bó hẹp.
  6. Khối ngoại, ETF/nâng hạng và rủi ro bên ngoài: dòng tiền ngắn hạn, thuế quan, địa chính trị.

FORMAT:

**I. THỊ TRƯỜNG - VĨ MÔ**

**1. [Tiêu đề sắc gọn]**
[Nội dung]

..."""
    return gemini_text(prompt, max_output_tokens=5200, label="ctck_macro", temperature=0.25)


def build_ctck_sector_section(reports: list[dict]) -> str:
    if not reports:
        return ""
    prompt = f"""Bạn là chuyên gia phân tích ngành cho nhà đầu tư chứng khoán Việt Nam.
Dưới đây là các báo cáo ngành/chuyên đề chính sách ngành từ CTCK trong {WEEKLY_CTCK_LOOKBACK_DAYS} ngày gần nhất.

{_ctck_report_blocks(reports)}

Viết phần **II. NGÀNH** cho bản tin cuối tuần.

YÊU CẦU:
- Chỉ viết các ngành/chủ đề thực sự xuất hiện trong báo cáo.
- Mỗi ngành phải đủ dày, không viết 1-2 câu hời hợt.
- Mỗi ngành gồm: quan điểm ngành, catalyst, rủi ro, rồi cổ phiếu được CTCK nhắc tới.
- Với mỗi cổ phiếu: viết 2-4 câu luận điểm đầu tư từ báo cáo; không tự bịa nếu báo cáo không nhắc.
- Không viết mục kết luận đầu tư cuối cùng.
- BOLD mọi số liệu quan trọng bằng **...**.

FORMAT:

**II. NGÀNH**

**1. [Tên ngành/chủ đề]**

Quan điểm ngành: [2-3 đoạn]

Catalyst: [1 đoạn]

Rủi ro: [1 đoạn]

Các cổ phiếu được CTCK nhắc tới:
- **MÃ:** [2-4 câu luận điểm]
- **MÃ:** [...]

..."""
    return gemini_text(prompt, max_output_tokens=5600, label="ctck_sector", temperature=0.25)


def build_weekly_ctck_digest(reports: list[dict]) -> str:
    macro_reports = [r for r in reports if r.get("bucket") == "macro"]
    sector_reports = [r for r in reports if r.get("bucket") == "sector"]
    print(f"  CTCK: {len(macro_reports)} báo cáo vĩ mô/chuyên đề | {len(sector_reports)} báo cáo ngành/chính sách ngành")

    macro_section = build_ctck_macro_section(macro_reports)
    sector_section = build_ctck_sector_section(sector_reports)

    today = now_vn().strftime("%d/%m/%Y")
    source_lines = ["\n\n**BÁO CÁO ĐÃ ĐỌC**"]
    for i, r in enumerate(reports, 1):
        source_lines.append(
            f"{i}. [{r.get('title')}]({r.get('url')}) — {r.get('source')} · {r.get('date')} · {r.get('type')}"
        )

    prompt = f"""Bạn là biên tập viên bản tin đầu tư cuối tuần.
Hãy ghép 2 phần dưới đây thành một bản tin email sạch, mạch lạc, không trùng lặp và không thêm mục kết luận cuối.

PHẦN VĨ MÔ:
{macro_section}

PHẦN NGÀNH:
{sector_section}

QUY TẮC:
- Giữ hai mục lớn: **I. THỊ TRƯỜNG - VĨ MÔ** và **II. NGÀNH**.
- Phần vĩ mô phải đầy đủ, dài hơn digest hằng ngày.
- Phần ngành phải liệt kê cổ phiếu theo từng ngành/chủ đề.
- Không viết mục "Kết luận đầu tư" cuối cùng.
- Không khuyến nghị mua/bán trực tiếp.
- BOLD số liệu quan trọng bằng **...**.
- Mở đầu bằng đúng tiêu đề:
📊 **BẢN TIN CTCK CUỐI TUẦN — {today}**
"""
    final = gemini_text(prompt, max_output_tokens=7600, label="ctck_final", temperature=0.2)
    return final.strip() + "\n".join(source_lines)


def run_weekly_ctck_digest(sent: dict, thread_id: str) -> None:
    t0 = time.time()
    print(f"[{now_vn().strftime('%H:%M:%S')}] Bắt đầu pipeline CTCK cuối tuần...")

    try:
        reports = collect_vietstock_ctck_reports()
        print(f"  VietStock: {len(reports)} báo cáo vĩ mô/ngành/chuyên đề")
    except Exception as e:
        print(f"  ⚠️  VietStock lỗi: {e}")
        reports = []

    if not reports:
        reports = collect_cafef_ctck_fallback()
        print(f"  CafeF fallback: {len(reports)} báo cáo ngành")

    if not reports:
        print("  ⚠️ Không có báo cáo CTCK phù hợp trong tuần.")
        return

    print("  Đang đọc nội dung PDF báo cáo...")
    reports = enrich_ctck_reports_with_text(reports)
    if not reports:
        print("  ⚠️ Không đọc được nội dung PDF báo cáo.")
        return
    print(f"  Đọc được {len(reports)} báo cáo ({sum(r.get('text_chars', 0) for r in reports)} ký tự PDF)")

    digest = build_weekly_ctck_digest(reports)
    send_email(digest, thread_id)

    sent[WEEKLY_CTCK_KEY] = time.time()
    save_sent(sent)
    print(f"  ✅ Gửi xong CTCK cuối tuần! Tổng: {time.time()-t0:.1f}s")


# ─── Markdown → HTML (dùng cho email) ───────────────────────────────────────
def md_to_html(text: str) -> str:
    text = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    text = re.sub(r"\[([^\]]+)\]\(([^)]+)\)",
                  lambda m: f'<a href="{m.group(2)}">{m.group(1)}</a>', text)
    text = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", text, flags=re.DOTALL)
    text = re.sub(r"(?<![*\w])\*([^*\n][^*\n]*?)\*(?![*\w])", r"<b>\1</b>", text)
    text = re.sub(r"^[ \t]*\*[ \t]+", "•  ", text, flags=re.MULTILINE)
    return text


# ─── Send Email ───────────────────────────────────────────────────────────────
THREAD_KEY = "_email_thread_id_"   # key đặc biệt lưu trong sent_urls.json


def get_or_create_thread_id(sent: dict) -> str:
    """Lấy Message-ID gốc của thread. Tạo mới nếu chưa có (lần chạy đầu tiên)."""
    if THREAD_KEY not in sent:
        sent[THREAD_KEY] = f"<tapro-digest-root-{uuid.uuid4().hex}@gmail.com>"
    return sent[THREAD_KEY]




def send_email(markdown_text: str, thread_id: str) -> None:
    if not all([EMAIL_SENDER, EMAIL_PASSWORD, EMAIL_RECIPIENT]):
        raise RuntimeError("Chưa cấu hình EMAIL_SENDER / EMAIL_APP_PASSWORD / EMAIL_RECIPIENT")
    try:
        today = now_vn().strftime("%d/%m/%Y")
        hour  = now_vn().strftime("%H:%M")

        # Subject cố định → Gmail gom tất cả vào 1 thread
        subject = "📊 TApro — Bản tin thị trường"

        # Message-ID riêng cho email này
        this_msg_id = f"<tapro-{int(time.time())}-{uuid.uuid4().hex[:8]}@gmail.com>"

        # Chuyển Markdown → HTML
        body_html = md_to_html(markdown_text)

        html = f"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <style>
    body      {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
                 font-size: 15px; background: #f5f5f5; margin: 0; padding: 20px; color: #1a1a1a; }}
    .card     {{ background: #fff; border-radius: 12px; max-width: 680px;
                 margin: 0 auto; padding: 32px 36px; box-shadow: 0 2px 8px rgba(0,0,0,.08); }}
    .timestamp{{ font-size: 14px; color: #888; margin-bottom: 20px; }}
    b         {{ color: #111; }}
    a         {{ color: #1a73e8; text-decoration: none; font-weight: 500; }}
    a:hover   {{ text-decoration: underline; }}
    p         {{ font-size: 15px; line-height: 1.8; margin: 10px 0; }}
    .footer   {{ font-size: 13px; color: #bbb; margin-top: 28px; text-align: center; }}
  </style>
</head>
<body>
  <div class="card">
    <div class="timestamp">🕐 {today} · {hour} (GMT+7)</div>
    {body_html.replace(chr(10), '<br>')}
    <div class="footer">TApro Daily Digest · Powered by Gemini AI</div>
  </div>
</body>
</html>"""

        # Hỗ trợ nhiều email: EMAIL_RECIPIENT có thể là "a@gmail.com,b@gmail.com,..."
        recipients = [e.strip() for e in EMAIL_RECIPIENT.split(",") if e.strip()]
        if not recipients:
            raise RuntimeError("EMAIL_RECIPIENT không có địa chỉ hợp lệ")

        msg = MIMEMultipart("alternative")
        msg["Subject"]    = subject
        msg["From"]       = f"Tin tức hàng ngày <{EMAIL_SENDER}>"
        msg["To"]         = ", ".join(recipients)
        msg["Message-ID"] = this_msg_id
        # Gom vào 1 thread bằng cách reference về message gốc
        msg["In-Reply-To"] = thread_id
        msg["References"]  = thread_id
        msg.attach(MIMEText(html, "html", "utf-8"))

        with smtplib.SMTP_SSL("smtp.gmail.com", 465) as smtp:
            smtp.login(EMAIL_SENDER, EMAIL_PASSWORD)
            smtp.sendmail(EMAIL_SENDER, recipients, msg.as_string())
        print(f"  ✅ Đã gửi email → {len(recipients)} địa chỉ: {', '.join(recipients)}")
    except Exception as e:
        print(f"  ⚠️  Gửi email thất bại: {e}")
        raise

    cleanup_old_emails()


_IMAP_MONTHS = ("", "Jan", "Feb", "Mar", "Apr", "May", "Jun",
                "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


def _find_imap_mailbox(imap: imaplib.IMAP4_SSL, special_attr: str) -> str | None:
    """Tìm tên thư mục IMAP theo thuộc tính RFC 6154 (\\All, \\Trash) — chạy đúng mọi ngôn ngữ Gmail."""
    status, lines = imap.list()
    if status != "OK" or not lines:
        return None
    for raw in lines:
        if not isinstance(raw, bytes):
            continue
        line = raw.decode("utf-8", errors="ignore")
        m = re.match(r'^\(([^)]*)\)\s+"[^"]*"\s+(.+)$', line)
        if not m:
            continue
        attrs, name = m.group(1), m.group(2).strip()
        if special_attr in attrs.split():
            if not (name.startswith('"') and name.endswith('"')):
                name = f'"{name}"'
            return name
    return None


def cleanup_old_emails(retention_days: int = EMAIL_RETENTION_DAYS) -> None:
    """Chuyển các email TApro cũ hơn retention_days ngày vào Thùng rác qua Gmail IMAP."""
    if retention_days <= 0 or not (EMAIL_SENDER and EMAIL_PASSWORD):
        return
    cutoff = now_vn() - timedelta(days=retention_days)
    imap_date = f"{cutoff.day:02d}-{_IMAP_MONTHS[cutoff.month]}-{cutoff.year}"
    try:
        with imaplib.IMAP4_SSL("imap.gmail.com", 993, timeout=25) as imap:
            imap.login(EMAIL_SENDER, EMAIL_PASSWORD)
            all_mail = _find_imap_mailbox(imap, r"\All") or '"[Gmail]/All Mail"'
            trash_box = _find_imap_mailbox(imap, r"\Trash") or '"[Gmail]/Trash"'

            selected_box = all_mail
            status, _ = imap.select(selected_box)
            if status != "OK":
                selected_box = "INBOX"
                status, _ = imap.select(selected_box)
            if status != "OK":
                print(f"  ⚠️  Không mở được mailbox để dọn email cũ ({all_mail} / INBOX)")
                return

            # Ưu tiên X-GM-RAW (khớp chính xác tiêu đề tiếng Việt/emoji như thanh tìm kiếm Gmail)
            raw_query = f'"from:{EMAIL_SENDER} subject:TApro older_than:{retention_days}d -in:trash"'
            status, data = imap.uid("SEARCH", None, "X-GM-RAW", raw_query)
            if status != "OK":
                status, data = imap.uid(
                    "SEARCH", None, "BEFORE", imap_date,
                    "FROM", f'"{EMAIL_SENDER}"', "SUBJECT", '"TApro"',
                )
            if status != "OK":
                print("  ⚠️  Tìm kiếm email cũ qua IMAP thất bại")
                return

            uids = data[0].split() if (data and data[0]) else []
            if not uids:
                print(f"  ℹ️  Không có email TApro nào cũ hơn {retention_days} ngày cần dọn ({selected_box})")
                return

            moved = 0
            for i in range(0, len(uids), 100):
                batch = b",".join(uids[i:i + 100])
                st, _ = imap.uid("MOVE", batch, trash_box)
                if st != "OK":
                    st_cp, _ = imap.uid("COPY", batch, trash_box)
                    if st_cp == "OK":
                        imap.uid("STORE", batch, "+FLAGS", r"(\Deleted)")
                        imap.expunge()
                        st = "OK"
                if st == "OK":
                    moved += len(uids[i:i + 100])
            print(f"  🗑️  Đã chuyển {moved}/{len(uids)} email cũ hơn {retention_days} ngày vào {trash_box}")
    except Exception as e:
        print(f"  ⚠️  Dọn email cũ thất bại (không ảnh hưởng bản tin): {e}")


# ─── Dedup giữa các lần chạy ──────────────────────────────────────────────────
SENT_FILE = "sent_urls.json"
SENT_RETAIN_DAYS = 3  # nhớ URL đã gửi trong 3 ngày


def load_sent() -> dict:
    """Đọc danh sách URL đã gửi, tự loại bỏ entry quá cũ.
    Giữ lại các key đặc biệt (bắt đầu bằng _) như _email_thread_id_."""
    try:
        with open(SENT_FILE, encoding="utf-8") as f:
            data = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}
    cutoff = time.time() - SENT_RETAIN_DAYS * 86400
    result = {}
    for k, v in data.items():
        if k.startswith("_"):          # key đặc biệt → giữ mãi mãi
            result[k] = v
        elif isinstance(v, (int, float)) and v >= cutoff:  # URL → prune nếu cũ
            result[k] = v
    return result


def save_sent(sent: dict) -> None:
    with open(SENT_FILE, "w", encoding="utf-8") as f:
        json.dump(sent, f, ensure_ascii=False, indent=2)


# ─── Main pipeline ────────────────────────────────────────────────────────────
def main():
    t0 = time.time()
    print(f"[{now_vn().strftime('%H:%M:%S')}] Bắt đầu pipeline...")
    sent = load_sent()
    thread_id = get_or_create_thread_id(sent)  # lấy/tạo thread ID cho email

    if should_run_weekly_ctck(sent):
        run_weekly_ctck_digest(sent, thread_id)
        return

    url_count = sum(1 for k in sent if not k.startswith("_"))
    print(f"  Đã có {url_count} URL trong lịch sử (3 ngày gần nhất)")

    # Tier 1: Thu thập URL song song (trong nước + quốc tế full-text)
    collectors = {
        "VnEconomy":    collect_vneconomy,
        "CafeF":        collect_cafef,
        "SaigonTimes":  collect_sgt,
        "NhipCauDauTu": collect_ncdt,
        "BaoDauTu":     collect_bdt,
        "BBW":          collect_bbw,
        "CNBC":         collect_cnbc,
        "YahooFinance": collect_yahoo_finance,
        "BBCBusiness":  collect_bbc_business,
    }
    intl_sources = {"CNBC", "YahooFinance", "BBCBusiness"}
    sources: dict[str, list[str]] = {}
    with ThreadPoolExecutor(max_workers=9) as ex:
        futs = {ex.submit(fn): name for name, fn in collectors.items()}
        for f in as_completed(futs):
            name = futs[f]
            try: sources[name] = f.result()
            except Exception: sources[name] = []
    total_urls = sum(len(v) for v in sources.values())
    # Loại bỏ URL đã gửi ở các lần chạy gần đây
    for src in sources:
        sources[src] = [u for u in sources[src] if u not in sent]
    after_dedup = sum(len(v) for v in sources.values())
    print(f"  Tier1: {total_urls} URLs ({after_dedup} sau khi loại trùng) ({time.time()-t0:.1f}s)")

    # Tier 2: Fetch + filter (tối đa 15 bài/nguồn VN, 10 bài/nguồn quốc tế)
    tier2_by_src: dict[str, list[dict]] = {name: [] for name in collectors}
    with ThreadPoolExecutor(max_workers=12) as ex:
        futs2 = []
        for src, urls in sources.items():
            limit = 10 if src in intl_sources else 15
            for u in urls[:limit]:
                futs2.append(ex.submit(process, src, u))
        for f in as_completed(futs2):
            try:
                r = f.result()
                if r:
                    tier2_by_src.setdefault(r["source"], []).append(r)
            except Exception:
                pass

    # Round-robin giữa các nguồn để cả tin VN lẫn quốc tế đều được chấm điểm công bằng
    tier2: list[dict] = []
    idx = 0
    while len(tier2) < 65:
        added = False
        for name in collectors:
            bucket = tier2_by_src.get(name, [])
            if idx < len(bucket):
                tier2.append(bucket[idx])
                added = True
                if len(tier2) >= 65:
                    break
        if not added:
            break
        idx += 1
    intl_t2 = sum(1 for a in tier2 if a["source"] in intl_sources)
    print(f"  Tier2: {len(tier2)} bài qua filter (VN: {len(tier2)-intl_t2}, Quốc tế: {intl_t2}) ({time.time()-t0:.1f}s)")

    if not tier2:
        print("⚠️ Hôm nay không có bài nào qua filter.")
        return

    # Tier 3: Gemini score (2 workers, delay 2s — tránh 429)
    scored: list[dict] = []
    with ThreadPoolExecutor(max_workers=2) as ex:
        futs3 = {ex.submit(score, art): art for art in tier2}
        for f in as_completed(futs3):
            try:
                s = f.result()
                if s:
                    art = futs3[f]
                    art["score"] = s
                    scored.append(art)
            except Exception:
                pass
    print(f"  Tier3: {len(scored)} bài scored ({time.time()-t0:.1f}s)")
    if tier2 and not scored:
        raise RuntimeError(
            f"Tier3 scoring failed for all {len(tier2)} articles. "
            "Kiểm tra log 'Score fail' phía trên, GEMINI_API_KEY, GEMINI_MODEL hoặc lỗi quota/API."
        )

    # Dedup cross-source
    def title_key(t): return re.sub(r"[^\w\s]", "", t.lower())
    clusters: list[list[dict]] = []
    for art in sorted(scored, key=lambda x: -x["score"]["total"]):
        tk = title_key(art["title"])
        placed = False
        for c in clusters:
            if difflib.SequenceMatcher(None, tk, title_key(c[0]["title"])).ratio() > 0.50:
                c.append(art); placed = True; break
        if not placed: clusters.append([art])
    final = [c[0] for c in clusters]
    final.sort(key=lambda x: -x["score"]["total"])

    # Lấy bài đáng đọc (full summary) và bài tham khảo (snippet)
    top  = [a for a in final if a["score"]["total"] >= MIN_SCORE][:14]
    refs = [a for a in final if a["score"]["total"] == MIN_SCORE - 1][:8]  # điểm 6
    print(f"  Top bài (>={MIN_SCORE} điểm): {len(top)} bài | Tham khảo: {len(refs)} bài")

    using_refs_as_digest = False
    if not top:
        if not refs:
            print(f"  ⚠️ Hôm nay không có bài nào đạt ≥{MIN_SCORE - 1} điểm để gửi.")
            return
        print(f"  ⚠️ Không có bài ≥{MIN_SCORE}; gửi bản tin rút gọn từ {len(refs)} bài điểm {MIN_SCORE - 1}.")
        digest = build_fallback_digest(refs, MIN_SCORE - 1)
        using_refs_as_digest = True
    else:
        # Tạo digest chính từ Gemini
        print(f"  Đang tạo bản tin từ {len(top)} bài...")
        digest = build_digest(top)

    # Gắn thêm phần Tin tham khảo — chèn TRƯỚC phần Rủi ro & Gợi ý
    if refs and not using_refs_as_digest:
        ref_lines = ["\n\n📎 **TIN THAM KHẢO**\n"]
        for a in refs:
            summary = a["score"].get("summary", "").strip()
            ref_lines.append(
                f"• **{a['title']}**\n"
                f"  {summary}\n"
                f"  [đọc thêm]({a['url']})\n"
            )
        ref_block = "\n".join(ref_lines)

        # Tìm vị trí phần ⚠️ RỦI RO để chèn refs trước nó
        split_marker = None
        for marker in ["⚠️", "⚠"]:
            idx = digest.find(marker)
            if idx != -1:
                split_marker = idx
                break

        if split_marker is not None:
            digest = digest[:split_marker].rstrip() + ref_block + "\n\n" + digest[split_marker:]
        else:
            digest += ref_block  # fallback: nếu không tìm thấy thì append cuối

    # Bloomberg Highlights — score bằng title + description theo tiêu chí góc nhìn/độ sâu
    print("  Đang lấy Bloomberg highlights...")
    bloomberg_top = []
    try:
        bloomberg_arts = collect_bloomberg()
        print(f"    → {len(bloomberg_arts)} bài từ Bloomberg RSS (markets/economics/politics/opinion)")
        bloomberg_scored = []
        for a in bloomberg_arts:   # score toàn bộ bài
            s = score_bloomberg(a)
            if s and s["total"] >= 6:   # ngưỡng 6/9 (insight + human_relevance + timeless_value)
                bloomberg_scored.append({**a, "score": s})
        bloomberg_scored.sort(key=lambda x: -x["score"]["total"])
        bloomberg_top = bloomberg_scored[:5]

        if bloomberg_top:
            blm_lines = ["\n\n🌐 **BLOOMBERG HIGHLIGHTS**\n"]
            for a in bloomberg_top:
                summary = a["score"].get("summary", "").strip()
                is_opinion = "/opinion/" in a["url"]
                topic = a["score"].get("topic", "").strip()
                label = "Opinion" if is_opinion else "Bloomberg"
                if topic:
                    label = f"{label} · {topic}"
                archive_url = f"https://archive.ph/newest/{a['url']}"
                blm_lines.append(
                    f"• **{a['title']}**  _{label}_\n"
                    f"  {summary}\n"
                    f"  [archive.ph]({archive_url})\n"
                )
            digest += "\n".join(blm_lines)
            print(f"  Bloomberg: {len(bloomberg_top)} bài highlights ({sum(1 for a in bloomberg_top if '/opinion/' in a['url'])} opinion)")
        else:
            print("  Bloomberg: không có bài nào đủ điểm")
    except Exception as e:
        print(f"  ⚠️  Bloomberg lỗi: {e}")

    # Project Syndicate — opinion từ economists/thought leaders
    print("  Đang lấy Project Syndicate...")
    ps_top = []
    try:
        ps_arts = collect_project_syndicate()
        print(f"    → {len(ps_arts)} bài từ Project Syndicate homepage (editorial picks)")
        ps_scored = []
        for a in ps_arts:
            s = score_bloomberg(a)   # dùng chung prompt score
            if s and s["total"] >= 6:
                ps_scored.append({**a, "score": s})
        ps_scored.sort(key=lambda x: -x["score"]["total"])
        ps_top = ps_scored[:3]
        if ps_top:
            ps_lines = ["\n\n🧠 **PROJECT SYNDICATE**\n"]
            for a in ps_top:
                summary = a["score"].get("summary", "").strip()
                archive_url = f"https://archive.ph/newest/{a['url']}"
                ps_lines.append(
                    f"• **{a['title']}**\n"
                    f"  {summary}\n"
                    f"  [archive.ph]({archive_url})\n"
                )
            digest += "\n".join(ps_lines)
            print(f"  Project Syndicate: {len(ps_top)} bài highlights")
        else:
            ps_top = []
            print("  Project Syndicate: không có bài nào đủ điểm")
    except Exception as e:
        ps_top = []
        print(f"  ⚠️  Project Syndicate lỗi: {e}")

    # Investing.com RSS — headlines kinh tế & thị trường (link gốc vì trang chi tiết chặn HTTP 403)
    print("  Đang lấy Investing.com RSS...")
    inv_top = []
    try:
        inv_arts = [a for a in collect_investing_rss() if a["url"] not in sent]
        print(f"    → {len(inv_arts)} bài từ Investing.com RSS (economy/stock-market)")
        inv_scored = []
        for a in inv_arts:
            s = score_bloomberg(a)
            if s and s["total"] >= 6:
                inv_scored.append({**a, "score": s})
        inv_scored.sort(key=lambda x: -x["score"]["total"])
        inv_top = inv_scored[:3]
        if inv_top:
            inv_lines = ["\n\n📈 **INVESTING.COM HEADLINES**\n"]
            for a in inv_top:
                summary = a["score"].get("summary", "").strip()
                topic = a["score"].get("topic", "").strip()
                label = f"Investing.com · {topic}" if topic else "Investing.com"
                inv_lines.append(
                    f"• **{a['title']}**  _{label}_\n"
                    f"  {summary}\n"
                    f"  [đọc thêm]({a['url']})\n"
                )
            digest += "\n".join(inv_lines)
            print(f"  Investing.com: {len(inv_top)} bài highlights")
        else:
            print("  Investing.com: không có bài nào đủ điểm")
    except Exception as e:
        inv_top = []
        print(f"  ⚠️  Investing.com lỗi: {e}")

    # Góc nhìn 24h — chỉ xuất hiện trong bản tin sáng 6-7h giờ Việt Nam
    if should_send_insight(sent):
        print("  Đang tạo Góc nhìn 24h...")
        try:
            insight_articles = collect_recent_articles_for_insight(
                sent,
                top + refs + bloomberg_top + ps_top + inv_top,
            )
            print(f"    → {len(insight_articles)} bài cho insight 24h")
            insight_section = build_insight_section(insight_articles)
            if insight_section:
                digest += insight_section
                sent[INSIGHT_KEY] = time.time()
                print("  Góc nhìn 24h: đã thêm vào email")
            else:
                print("  Góc nhìn 24h: chưa đủ dữ liệu để tạo")
        except Exception as e:
            print(f"  ⚠️  Góc nhìn 24h lỗi: {e}")
    else:
        print("  Góc nhìn 24h: bỏ qua vì ngoài khung sáng hoặc hôm nay đã gửi")

    # Gửi Email
    try:
        send_email(digest, thread_id)
    except Exception as e:
        print(f"  ❌ Email thất bại: {e}")
        raise

    # Cập nhật danh sách URL đã gửi (cả top, refs và Investing.com)
    now = time.time()
    for a in top + refs + inv_top:
        sent[a["url"]] = now
    save_sent(sent)
    print(f"  💾 Đã lưu {len(top)+len(refs)+len(inv_top)} URL vào {SENT_FILE} (tổng: {len(sent)} URL)")
    print(f"  ✅ Gửi xong! Tổng: {time.time()-t0:.1f}s")


if __name__ == "__main__":
    main()
