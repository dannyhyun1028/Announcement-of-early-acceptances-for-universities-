import hashlib
import html as html_lib
import json
import os
import re
import sqlite3
import threading
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

import requests
from flask import Flask, Response, jsonify, request

app = Flask(__name__)


@app.after_request
def add_cors_headers(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return resp

KST = timezone(timedelta(hours=9))
DATA_DIR = os.environ.get("DATA_DIR", ".")
DB_PATH = os.path.join(DATA_DIR, "susi_cache.db")

RSS_QUERIES = [
    "2027 수시 조기발표",
    "2027 수시 최초합격자 발표",
    "인하대 수시 합격자 발표",
]

WATCH_UNIVS = [
    "인하대", "성균관대", "건국대", "중앙대", "한국외대", "고려대", "연세대", "서울대",
    "한양대", "경희대", "서강대", "이화여대", "동국대", "서울시립대", "홍익대", "국민대",
    "숭실대", "세종대", "아주대", "단국대", "인천대", "가천대", "경기대", "명지대",
    "서울과기대", "한국항공대", "숙명여대", "한동대", "삼육대", "영남대", "경북대", "부산대",
    "한국공학대", "금오공대", "한국기술교육대",
]

ALREADY_EARLY_DONE = {
    "동국대", "이화여대", "상명대", "한양대", "경희대", "호서대",
    "가천대", "경기대", "영남대", "서울과기대", "명지대", "한동대",
}

UNIV_ADMISSION_PAGES = [
    ("인하대", "https://admission.inha.ac.kr/admission/html/main/main.asp"),
    ("한국공학대", "https://iphak.tukorea.ac.kr/guide/notice.htm"),
    ("금오공대", "https://iphak.kumoh.ac.kr/ipsi/sub010201.do"),
    ("한국기술교육대", "https://ipsi.koreatech.ac.kr/intro.html"),
    ("단국대", "https://ipsi.dankook.ac.kr/jukjeon/main.html"),
    ("단국대(천안)", "https://ipsi.dankook.ac.kr/cheonan/main.html"),
    ("고려대(세종)", "https://sejong.korea.ac.kr"),
    ("성균관대", "https://admission.skku.edu"),
    ("한양대", "https://go.hanyang.ac.kr"),
    ("경희대", "https://iphak.khu.ac.kr"),
    ("서강대", "https://adms.sogang.ac.kr"),
    ("중앙대", "https://admission.cau.ac.kr"),
    ("한국외대", "https://adms.hufs.ac.kr"),
    ("건국대", "https://enter.konkuk.ac.kr"),
    ("동국대", "https://ipsi.dongguk.edu"),
    ("서울대", "https://admission.snu.ac.kr"),
    ("연세대", "https://admission.yonsei.ac.kr"),
    ("고려대", "https://oku.korea.ac.kr"),
    ("서울시립대", "https://admission.uos.ac.kr"),
    ("홍익대", "https://admission.hongik.ac.kr"),
    ("국민대", "https://admission.kookmin.ac.kr"),
    ("숭실대", "https://admission.ssu.ac.kr"),
    ("세종대", "https://ipsi.sejong.ac.kr"),
    ("아주대", "https://www.iajou.ac.kr"),
    ("인천대", "https://admission.inu.ac.kr"),
    ("가천대", "https://admission.gachon.ac.kr"),
    ("경기대", "https://enter.kyonggi.ac.kr"),
    ("서울과기대", "https://admission.seoultech.ac.kr"),
    ("한국항공대", "https://ibhak.kau.ac.kr"),
    ("숙명여대", "https://admission.sookmyung.ac.kr"),
    ("한동대", "https://admissions.handong.edu/inform/notice/"),
    ("명지대", "https://ipsi.mju.ac.kr"),
    ("삼육대", "https://ipsi.syu.ac.kr"),
    ("광운대", "https://iphak.kw.ac.kr"),
    ("이화여대", "https://admission.ewha.ac.kr"),
    ("경북대", "https://ipsi.knu.ac.kr"),
    ("부산대", "https://go.pusan.ac.kr"),
    ("충남대", "https://ipsi.cnu.ac.kr"),
    ("전남대", "https://admission.jnu.ac.kr"),
    ("가톨릭대", "https://ipsi.catholic.ac.kr"),
    ("영남대", "https://enter.yu.ac.kr"),
    ("상명대", "https://admission.smu.ac.kr"),
    ("여주대", "https://ipsi.yit.ac.kr"),
    ("호서대", "https://ipsi.hoseo.ac.kr"),
    ("순천향대", "https://ipsi.sch.ac.kr"),
    ("국립공주대", "https://ipsi.kongju.ac.kr"),
    ("연세대(미래)", "https://admission.yonsei.ac.kr/mirae"),
    ("한양대(ERICA)", "https://goerica.hanyang.ac.kr"),
    ("동국대(WISE)", "https://ipsi.dongguk.ac.kr"),
    ("총신대", "https://admission.chongshin.ac.kr"),
]

EXCLUDE_WORDS = (
    "1단계", "응시확인서", "면접고사", "고사장", "유의사항",
    "모집요강", "경쟁률", "정시", "편입", "재외국민", "외국인", "예정",
)


def _get_conn():
    conn = sqlite3.connect(DB_PATH, timeout=5)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS cache (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS custom_univs (
            id TEXT PRIMARY KEY,
            data TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS univ_scan_cache (
            univ TEXT PRIMARY KEY,
            ok INTEGER NOT NULL,
            hit_json TEXT,
            checked_ts REAL NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS visitors (
            vid TEXT PRIMARY KEY,
            last_seen REAL NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS site_stats (
            key TEXT PRIMARY KEY,
            val INTEGER NOT NULL
        )
        """
    )
    return conn


def _is_univ_domain(url):
    u = (url or "").lower()
    if any(bad in u for bad in ("museum.", "library.", "lib.", "dorm.", "press.", "job.", "graduate.", "grad.")):
        return False
    return (".ac.kr" in u or ".edu" in u) and not u.endswith((".pdf", ".hwp", ".hwpx", ".zip"))


def _extract_base_domain(url):
    m = re.search(r"([a-z0-9-]+\.(?:ac\.kr|edu))(?:/|$)", (url or "").lower())
    return m.group(1) if m else ""


def _admission_score(url):
    u = (url or "").lower()
    if not _is_univ_domain(u):
        return -1
    score = 1
    if any(k in u for k in ("ipsi.", "iphak.", "admission.", "admissions.", "enter.", "entrance.", "ibhak.", "adms.", "go.")):
        score += 10
    if any(k in u for k in ("/ipsi", "/iphak", "/admission", "/enter", "/entrance")):
        score += 4
    if ".ac.kr" in u:
        score += 2
    return score


def _get_all_univ_pages():
    pages = list(UNIV_ADMISSION_PAGES)
    seen = {u for u, _ in pages}
    for item in _read_custom_univs():
        u = item.get("univ")
        url = item.get("customUrl")
        if u and url and _is_univ_domain(url) and u not in seen:
            seen.add(u)
            pages.append((u, url))
    return pages


def _read_scan_cache():
    try:
        with _get_conn() as conn:
            rows = conn.execute("SELECT univ, ok, hit_json, checked_ts FROM univ_scan_cache").fetchall()
            out = {}
            for u, ok, hj, ts in rows:
                out[u] = {"ok": bool(ok), "hit": json.loads(hj) if hj else None, "checked_ts": float(ts)}
            return out
    except Exception:
        return {}


def _write_scan_results(results):
    if not results:
        return
    now_ts = time.time()
    try:
        with _get_conn() as conn:
            for u, ok, hit in results:
                conn.execute(
                    "INSERT OR REPLACE INTO univ_scan_cache (univ, ok, hit_json, checked_ts) VALUES (?, ?, ?, ?)",
                    (u, 1 if ok else 0, json.dumps(hit, ensure_ascii=False) if hit else None, now_ts),
                )
            conn.commit()
    except Exception:
        pass


def _read_custom_univs():
    try:
        with _get_conn() as conn:
            rows = conn.execute("SELECT data FROM custom_univs").fetchall()
            return [json.loads(r[0]) for r in rows]
    except Exception:
        return []


def _save_custom_univ(item):
    try:
        with _get_conn() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO custom_univs (id, data) VALUES (?, ?)",
                (item["id"], json.dumps(item, ensure_ascii=False)),
            )
            conn.commit()
    except Exception:
        pass


def _read_cache():
    try:
        with _get_conn() as conn:
            row = conn.execute("SELECT value FROM cache WHERE key = 'news'").fetchone()
            if row:
                return json.loads(row[0])
    except Exception:
        pass
    return {"checked_at": "", "items": [], "early_hits": [], "early_summary": ""}


def _write_cache(payload):
    try:
        with _get_conn() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO cache (key, value) VALUES ('news', ?)",
                (json.dumps(payload, ensure_ascii=False),),
            )
            conn.commit()
    except Exception:
        pass


def _decode_resp(resp):
    raw = resp.content
    ct = (resp.headers.get("content-type") or "").lower()
    if "euc-kr" in ct or "cp949" in ct:
        return raw.decode("cp949", errors="replace")
    try:
        text = raw.decode("utf-8")
        if "charset=euc-kr" in text[:1500].lower():
            return raw.decode("cp949", errors="replace")
        return text
    except UnicodeDecodeError:
        return raw.decode("cp949", errors="replace")


def _clean_text(s):
    s = re.sub(r"<[^>]+>", " ", s)
    s = html_lib.unescape(s)
    return re.sub(r"\s+", " ", s).strip()


def _check_one_univ(univ, url):
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Accept-Language": "ko-KR,ko;q=0.9",
    }
    try:
        resp = requests.get(url, timeout=(1.5, 2.5), headers=headers, allow_redirects=True)
        if resp.status_code >= 400:
            return False, None
        body = _decode_resp(resp)
        body = re.sub(r"<!--.*?-->", " ", body, flags=re.S)
        body = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", body, flags=re.S | re.I)

        candidates = []
        for m in re.finditer(r"<a\b[^>]*>(.*?)</a>", body, flags=re.S | re.I):
            txt = _clean_text(m.group(1))
            if 8 <= len(txt) <= 140:
                candidates.append(txt)
        for m in re.finditer(r"<(?:h[1-4]|li|tr|p)\b[^>]*>(.*?)</(?:h[1-4]|li|tr|p)>", body, flags=re.S | re.I):
            txt = _clean_text(m.group(1))
            if 8 <= len(txt) <= 140:
                candidates.append(txt)

        seen_line = set()
        for line in candidates:
            if line in seen_line:
                continue
            seen_line.add(line)
            if "2027" not in line:
                continue
            if not ("최초" in line and "합격" in line) and not ("수시" in line and "합격자 발표" in line):
                continue
            if any(w in line for w in EXCLUDE_WORDS):
                continue
            base_univ = univ.split("(")[0]
            return True, {
                "univ": univ,
                "title": f"[{univ} 입학처] {line}",
                "pub": "입학처 직접확인",
                "link": resp.url or url,
                "is_new_candidate": base_univ not in ALREADY_EARLY_DONE,
                "source": "입학처",
            }
        return True, None
    except Exception:
        return False, None


def _fetch_one_rss(q):
    headers = {"User-Agent": "Mozilla/5.0"}
    url = (
        "https://news.google.com/rss/search?"
        f"q={requests.utils.quote(q)}&hl=ko&gl=KR&ceid=KR:ko"
    )
    rows = []
    try:
        resp = requests.get(url, timeout=(1.5, 2.5), headers=headers)
        if resp.status_code != 200:
            return rows
        root = ET.fromstring(resp.text)
        for it in root.findall(".//item")[:8]:
            title = (it.findtext("title") or "").strip()
            link = (it.findtext("link") or "").strip()
            pub_raw = (it.findtext("pubDate") or "").strip()
            if not title:
                continue
            pub_str = ""
            sort_ts = 0.0
            if pub_raw:
                try:
                    dt = parsedate_to_datetime(pub_raw).astimezone(KST)
                    pub_str = dt.strftime("%m/%d %H:%M")
                    sort_ts = dt.timestamp()
                except Exception:
                    pub_str = pub_raw[:16]
            rows.append({"title": title, "link": link, "pub": pub_str, "ts": sort_ts})
    except Exception:
        pass
    return rows


_bg_scan_running = False


def _scan_batch(batch):
    results = []
    ex = ThreadPoolExecutor(max_workers=16)
    try:
        futs = {ex.submit(_check_one_univ, u, url): u for u, url in batch}
        try:
            for fut in as_completed(futs, timeout=4.2):
                u = futs[fut]
                try:
                    ok, hit = fut.result()
                    results.append((u, ok, hit))
                except Exception:
                    pass
        except Exception:
            pass
    finally:
        ex.shutdown(wait=False, cancel_futures=True)
    _write_scan_results(results)
    return results


def _cleanup_fake_custom_univs():
    now_ts = int(time.time())
    try:
        with _get_conn() as conn:
            row = conn.execute("SELECT val FROM site_stats WHERE key = 'last_cleanup_ts'").fetchone()
            if row and (now_ts - int(row[0])) < 86400:
                return
            conn.execute(
                "INSERT OR REPLACE INTO site_stats (key, val) VALUES ('last_cleanup_ts', ?)",
                (now_ts,),
            )
            conn.commit()
    except Exception:
        return

    for item in _read_custom_univs():
        uid = item.get("id")
        u_name = item.get("univ") or ""
        url = item.get("customUrl") or ""
        core = re.sub(r"(대학교|대)$", "", u_name).strip()
        if not uid or not core or not url:
            continue
        try:
            rr = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=(2.5, 3.5), verify=False)
            if rr.status_code != 200 or len(rr.text) < 500:
                continue
            rr.encoding = rr.apparent_encoding or "utf-8"
            txt = rr.text
            if (f"{core}대" in txt) or (core.endswith("여") and f"{core}자대" in txt):
                continue
            with _get_conn() as conn:
                conn.execute("DELETE FROM custom_univs WHERE id = ?", (uid,))
                conn.execute("DELETE FROM univ_scan_cache WHERE univ = ?", (u_name,))
                conn.commit()
        except Exception:
            continue


def _bg_scan_remaining(remaining, rss_collected):
    global _bg_scan_running
    try:
        for i in range(0, len(remaining), 16):
            _scan_batch(remaining[i:i + 16])
        _cleanup_fake_custom_univs()
        items, early_hits, early_summary = _build_summary_from_cache(rss_collected)
        if items or early_hits:
            _write_cache({
                "checked_at": datetime.now(KST).strftime("%m/%d %H:%M"),
                "checked_ts": time.time(),
                "items": items,
                "early_hits": early_hits,
                "early_summary": early_summary,
            })
    except Exception:
        pass
    finally:
        _bg_scan_running = False


def _build_summary_from_cache(collected):
    scan_map = _read_scan_cache()
    now_ts = datetime.now(KST).timestamp()
    fresh_cutoff = time.time() - 6 * 3600

    univ_ok_count = 0
    direct_hits = []
    for u, _ in _get_all_univ_pages():
        rec = scan_map.get(u)
        if not rec or rec["checked_ts"] < fresh_cutoff:
            continue
        if rec["ok"]:
            univ_ok_count += 1
        if rec["hit"]:
            direct_hits.append(rec["hit"])

    recent_cutoff = now_ts - 48 * 3600
    early_hits = list(direct_hits)
    seen_univ = {h["univ"].split("(")[0] for h in direct_hits}

    for item in collected:
        t = item["title"]
        if item.get("ts", 0) < recent_cutoff:
            continue
        if not ("합격" in t and ("최초" in t or "조기" in t or "발표" in t)):
            continue
        for u in WATCH_UNIVS:
            base_u = u.split("(")[0]
            if u in t and base_u not in seen_univ:
                seen_univ.add(base_u)
                early_hits.append(
                    {
                        "univ": u,
                        "title": t,
                        "pub": item["pub"],
                        "link": item["link"],
                        "is_new_candidate": base_u not in ALREADY_EARLY_DONE,
                        "source": "뉴스",
                    }
                )

    new_candidates = [h["univ"] for h in early_hits if h.get("is_new_candidate")]
    prefix = f"입학처 {univ_ok_count}곳 직접 확인 · "
    if new_candidates:
        early_summary = prefix + f"새 발표 감지: {', '.join(new_candidates)}"
    elif early_hits:
        early_summary = prefix + f"발표 확인: {', '.join(h['univ'] for h in early_hits[:6])}"
    else:
        early_summary = prefix + "새로 뜬 조기발표 없음"

    display_items = []
    for h in direct_hits[:4]:
        display_items.append(
            {"title": h["title"], "link": h["link"], "pub": h["pub"], "ts": now_ts}
        )
    display_items.extend(collected[:6])
    return display_items[:8], early_hits, early_summary


def _fetch_all():
    global _bg_scan_running
    all_pages = _get_all_univ_pages()
    scan_map = _read_scan_cache()
    all_pages_sorted = sorted(
        all_pages,
        key=lambda x: scan_map.get(x[0], {}).get("checked_ts", 0.0),
    )
    batch = all_pages_sorted[:16]
    remaining = all_pages_sorted[16:]

    rss_rows = []
    batch_results = []
    ex = ThreadPoolExecutor(max_workers=20)
    try:
        univ_futs = {ex.submit(_check_one_univ, u, url): u for u, url in batch}
        rss_futs = {ex.submit(_fetch_one_rss, q): q for q in RSS_QUERIES}
        try:
            for fut in as_completed(list(univ_futs.keys()) + list(rss_futs.keys()), timeout=4.5):
                try:
                    if fut in univ_futs:
                        ok, hit = fut.result()
                        batch_results.append((univ_futs[fut], ok, hit))
                    else:
                        rss_rows.extend(fut.result())
                except Exception:
                    pass
        except Exception:
            pass
    finally:
        ex.shutdown(wait=False, cancel_futures=True)

    _write_scan_results(batch_results)

    seen_titles = set()
    collected = []
    for r in rss_rows:
        if r["title"] in seen_titles:
            continue
        seen_titles.add(r["title"])
        collected.append(r)
    collected.sort(key=lambda x: x.get("ts", 0), reverse=True)

    stale_cutoff = time.time() - 1800
    stale_remaining = [
        p for p in remaining if scan_map.get(p[0], {}).get("checked_ts", 0.0) < stale_cutoff
    ]
    if stale_remaining and not _bg_scan_running:
        _bg_scan_running = True
        threading.Thread(
            target=_bg_scan_remaining,
            args=(stale_remaining, collected),
            daemon=True,
        ).start()

    return _build_summary_from_cache(collected)



def _compute_version():
    h = hashlib.md5()
    base = os.path.dirname(__file__)
    for fn in ("app.py", "index.html"):
        p = os.path.join(base, fn)
        if os.path.exists(p):
            with open(p, "rb") as f:
                h.update(f.read())
    return h.hexdigest()[:12]


APP_VERSION = _compute_version()


@app.get("/")
def index():
    with open(os.path.join(os.path.dirname(__file__), "index.html"), "r", encoding="utf-8") as f:
        page = f.read()
    cached = _read_cache()
    init_data = {
        "news": cached.get("items", []),
        "early_hits": cached.get("early_hits", []),
        "early_summary": cached.get("early_summary", ""),
        "custom_univs": _read_custom_univs(),
        "app_version": APP_VERSION,
    }
    inject = f"<script>window.initialData = {json.dumps(init_data, ensure_ascii=False)};</script>"
    page = page.replace("</head>", inject + "\n</head>", 1)
    return Response(page, mimetype="text/html; charset=utf-8")


@app.get("/api/version")
def version():
    return jsonify(version=APP_VERSION)


@app.get("/api/ping")
def ping_visitor():
    vid = (request.args.get("vid") or "").strip()[:64]
    is_first = request.args.get("first") == "1"
    now_ts = time.time()
    if vid:
        try:
            with _get_conn() as conn:
                conn.execute(
                    "INSERT OR REPLACE INTO visitors (vid, last_seen) VALUES (?, ?)",
                    (vid, now_ts),
                )
                if is_first:
                    conn.execute(
                        "INSERT INTO site_stats (key, val) VALUES ('total_views', 1) "
                        "ON CONFLICT(key) DO UPDATE SET val = val + 1"
                    )
                active_cnt = conn.execute(
                    "SELECT COUNT(*) FROM visitors WHERE last_seen >= ?",
                    (now_ts - 120,),
                ).fetchone()[0]
                row = conn.execute(
                    "SELECT val FROM site_stats WHERE key = 'peak_concurrent'"
                ).fetchone()
                prev_peak = row[0] if row else 0
                if active_cnt > prev_peak:
                    conn.execute(
                        "INSERT OR REPLACE INTO site_stats (key, val) VALUES ('peak_concurrent', ?)",
                        (active_cnt,),
                    )
                conn.commit()
        except Exception:
            pass
    return jsonify(ok=True)


@app.get("/api/stats")
def get_stats():
    pw = (request.args.get("pw") or "").strip()
    if pw != "1028":
        return jsonify(ok=False, error="invalid_password"), 403
    now_ts = time.time()
    concurrent = 0
    unique_visitors = 0
    total_views = 0
    peak_concurrent = 0
    try:
        with _get_conn() as conn:
            concurrent = conn.execute(
                "SELECT COUNT(*) FROM visitors WHERE last_seen >= ?",
                (now_ts - 120,),
            ).fetchone()[0]
            unique_visitors = conn.execute("SELECT COUNT(*) FROM visitors").fetchone()[0]
            r1 = conn.execute("SELECT val FROM site_stats WHERE key = 'total_views'").fetchone()
            total_views = r1[0] if r1 else 0
            r2 = conn.execute("SELECT val FROM site_stats WHERE key = 'peak_concurrent'").fetchone()
            peak_concurrent = r2[0] if r2 else concurrent
    except Exception:
        pass
    return jsonify(
        ok=True,
        concurrent=concurrent,
        peak_concurrent=peak_concurrent,
        unique_visitors=unique_visitors,
        total_views=total_views,
        custom_univs=_read_custom_univs(),
    )


@app.post("/api/admin/delete_univ")
def admin_delete_univ():
    body = request.get_json(silent=True) or {}
    pw = (body.get("pw") or request.args.get("pw") or "").strip()
    if pw != "1028":
        return jsonify(ok=False, error="invalid_password"), 403
    uid = (body.get("id") or "").strip()
    if not uid:
        return jsonify(ok=False, error="missing_id"), 400
    try:
        with _get_conn() as conn:
            row = conn.execute("SELECT data FROM custom_univs WHERE id = ?", (uid,)).fetchone()
            conn.execute("DELETE FROM custom_univs WHERE id = ?", (uid,))
            if row:
                u_name = json.loads(row[0]).get("univ")
                if u_name:
                    conn.execute("DELETE FROM univ_scan_cache WHERE univ = ?", (u_name,))
            conn.commit()
        return jsonify(ok=True, deleted=uid)
    except Exception as e:
        return jsonify(ok=False, error=str(e)), 500

@app.get("/api/load")
def load():
    cached = _read_cache()
    return jsonify(
        news=cached.get("items", []),
        early_hits=cached.get("early_hits", []),
        early_summary=cached.get("early_summary", ""),
        custom_univs=_read_custom_univs(),
    )


@app.get("/api/news")
def get_news():
    cached = _read_cache()
    return jsonify(
        ok=True,
        checked_at=cached.get("checked_at", ""),
        news=cached.get("items", []),
        early_hits=cached.get("early_hits", []),
        early_summary=cached.get("early_summary", ""),
    )


_refresh_lock = threading.Lock()
COOLDOWN_SECONDS = 60


@app.get("/api/refresh")
def refresh():
    cached = _read_cache()
    now_ts = time.time()
    if (now_ts - float(cached.get("checked_ts", 0))) < COOLDOWN_SECONDS and (cached.get("items") or cached.get("early_hits")):
        return jsonify(
            ok=True,
            checked_at=cached.get("checked_at", ""),
            news=cached.get("items", []),
            early_hits=cached.get("early_hits", []),
            early_summary=cached.get("early_summary", ""),
            source="cooldown_cache",
        )

    with _refresh_lock:
        cached = _read_cache()
        now_ts = time.time()
        if (now_ts - float(cached.get("checked_ts", 0))) < COOLDOWN_SECONDS and (cached.get("items") or cached.get("early_hits")):
            return jsonify(
                ok=True,
                checked_at=cached.get("checked_at", ""),
                news=cached.get("items", []),
                early_hits=cached.get("early_hits", []),
                early_summary=cached.get("early_summary", ""),
                source="cooldown_cache",
            )

        items, early_hits, early_summary = _fetch_all()
        now_str = datetime.now(KST).strftime("%m/%d %H:%M")
        if items or early_hits:
            payload = {
                "checked_at": now_str,
                "checked_ts": time.time(),
                "items": items,
                "early_hits": early_hits,
                "early_summary": early_summary,
            }
            _write_cache(payload)
            return jsonify(
                ok=True,
                checked_at=now_str,
                news=items,
                early_hits=early_hits,
                early_summary=early_summary,
                source="live",
            )

    cached = _read_cache()
    return jsonify(
        ok=True,
        checked_at=now_str,
        news=cached.get("items", []),
        early_hits=cached.get("early_hits", []),
        early_summary=cached.get("early_summary", "확인 중 일시 오류 (저장된 정보 표시)"),
        source="cache",
    )


def _search_univ_official(univ_q):
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Accept-Language": "ko-KR,ko;q=0.9",
    }
    candidates = []
    snippets = []

    def _run_naver():
        try:
            r = requests.get(
                "https://search.naver.com/search.naver",
                params={"query": f"{univ_q} 입학처 2027 수시"},
                headers=headers,
                timeout=(2.0, 3.0),
            )
            if r.status_code == 200:
                for m in re.findall(r'href="(https?://[^"]+)"', r.text):
                    if _is_univ_domain(m):
                        candidates.append(m)
        except Exception:
            pass

    def _run_ddg():
        try:
            r = requests.get(
                "https://html.duckduckgo.com/html/",
                params={"q": f"{univ_q} 입학처 2027 수시 합격자 발표"},
                headers=headers,
                timeout=(2.0, 3.0),
            )
            if r.status_code == 200:
                links = re.findall(r'class="result__a"[^>]*href="([^"]+)"[^>]*>(.*?)</a>', r.text, flags=re.S)
                for href, title in links[:10]:
                    real_href = href
                    if "uddg=" in href:
                        m = re.search(r"uddg=([^&]+)", href)
                        if m:
                            real_href = requests.utils.unquote(m.group(1))
                    snippets.append(_clean_text(title))
                    if _is_univ_domain(real_href):
                        candidates.append(real_href)
                snips = re.findall(r'class="result__snippet"[^>]*>(.*?)</a>', r.text, flags=re.S)
                for s in snips[:6]:
                    snippets.append(_clean_text(s))
        except Exception:
            pass

    def _run_wiki():
        try:
            os_r = requests.get(
                "https://ko.wikipedia.org/w/api.php",
                params={"action": "opensearch", "search": univ_q, "limit": 3, "format": "json"},
                headers=headers,
                timeout=(2.0, 2.5),
            )
            titles = []
            if os_r.status_code == 200:
                arr = os_r.json()
                if len(arr) >= 2 and isinstance(arr[1], list):
                    titles = [t for t in arr[1] if "대학" in t][:2]
            if not titles:
                wiki_q = univ_q[:-1] + "대학교" if univ_q.endswith("대") and not univ_q.endswith("대학교") else univ_q
                titles = [wiki_q]
            for wt in titles:
                r = requests.get(
                    "https://ko.wikipedia.org/w/api.php",
                    params={"action": "query", "titles": wt, "prop": "extlinks", "ellimit": 30, "format": "json"},
                    headers=headers,
                    timeout=(2.0, 2.5),
                )
                if r.status_code == 200:
                    pages = (r.json().get("query") or {}).get("pages") or {}
                    for p in pages.values():
                        for link in p.get("extlinks") or []:
                            u = link.get("*") or link.get("url") or ""
                            if _is_univ_domain(u):
                                candidates.append(u)
        except Exception:
            pass

    with ThreadPoolExecutor(max_workers=3) as ex:
        f1 = ex.submit(_run_naver)
        f2 = ex.submit(_run_ddg)
        f3 = ex.submit(_run_wiki)
        for f in (f1, f2, f3):
            try:
                f.result(timeout=4.0)
            except Exception:
                pass

    expanded = list(candidates)
    for c in candidates:
        base_dom = _extract_base_domain(c)
        if base_dom:
            for sub in ("ipsi", "admission", "iphak", "enter", "entrance"):
                expanded.append(f"https://{sub}.{base_dom}")
            expanded.append(f"https://www.{base_dom}")

    unique_cands = []
    seen_c = set()
    for c in expanded:
        if c not in seen_c:
            seen_c.add(c)
            unique_cands.append(c)
    unique_cands.sort(key=_admission_score, reverse=True)
    return unique_cands, snippets


@app.get("/api/lookup_univ")
def lookup_univ():
    q = (request.args.get("q") or "").strip()
    if len(q) < 2:
        return jsonify(ok=False, error="검색어가 너무 짧아요"), 400

    univ_name = q
    if not univ_name.endswith(("대", "대학교", ")")):
        univ_name = univ_name + "대"

    with ThreadPoolExecutor(max_workers=2) as ex:
        f_search = ex.submit(_search_univ_official, univ_name)
        f_rss = ex.submit(_fetch_one_rss, f"{univ_name} 2027 수시 합격자 발표")
        cand_urls, ddg_snips = f_search.result()
        rss_rows = f_rss.result()

    direct_hit = None
    verified = False
    found_url = ""
    core_name = re.sub(r"(대학교|대)$", "", univ_name).strip()
    cands_to_check = cand_urls[:12]
    if cands_to_check:
        def _verify_one(u):
            ok, hit = _check_one_univ(univ_name, u)
            if not ok:
                return (u, False, None)
            try:
                rr = requests.get(u, headers={"User-Agent": "Mozilla/5.0"}, timeout=(2.0, 2.5), verify=False)
                rr.encoding = rr.apparent_encoding or "utf-8"
                txt = rr.text
                if core_name and (f"{core_name}대" in txt or (core_name.endswith("여") and f"{core_name}자대" in txt)):
                    return (u, True, hit)
            except Exception:
                pass
            return (u, False, None)

        with ThreadPoolExecutor(max_workers=len(cands_to_check)) as ex:
            futs = [ex.submit(_verify_one, cu) for cu in cands_to_check]
            results_map = {}
            for fut in futs:
                try:
                    u, ok, hit = fut.result(timeout=4.0)
                    if ok:
                        results_map[u] = hit
                except Exception:
                    pass
            for cu in cands_to_check:
                if cu in results_map:
                    verified = True
                    found_url = cu
                    direct_hit = results_map[cu]
                    break

    if not verified:
        return jsonify(
            ok=False,
            error="공식 입학처를 확인하지 못해 서버에 올리지 않았어요. 정확한 대학 이름을 입력해 주세요.",
        ), 404

    all_text = " ".join(ddg_snips + [r["title"] for r in rss_rows])
    if direct_hit:
        all_text = direct_hit["title"] + " " + all_text

    status = "dec18"
    date_str = "12/18(금)"
    time_str = "입학처 확인"
    note_str = "입학처 검증 완료"

    if direct_hit:
        status = "done"
        date_str = "발표 확인"
        note_str = "입학처 공지 감지"
    else:
        m_date = re.search(r"12\s*[./월]\s*(\d{1,2})", all_text)
        if m_date:
            day = int(m_date.group(1))
            if 1 <= day <= 18:
                wd = ["월", "화", "수", "목", "금", "토", "일"][datetime(2026, 12, day).weekday()]
                date_str = f"12/{day}({wd})"
                if day <= 11:
                    status = "done"
                elif day <= 17:
                    status = "soon"
                else:
                    status = "dec18"

    slug = re.sub(r"[^0-9a-zA-Z가-힣]", "", univ_name)
    item = {
        "id": f"verified_{slug}",
        "univ": univ_name,
        "track": "수시 전체 전형 (입학처 검증)",
        "date": date_str,
        "time": time_str,
        "status": status,
        "note": note_str,
        "custom": False,
        "customUrl": found_url,
        "customLoc": "공식 입학처(.ac.kr) 검증됨",
    }
    _save_custom_univ(item)
    return jsonify(ok=True, item=item, direct_hit=bool(direct_hit), verified=True)


def _auto_refresh_loop():
    time.sleep(120)
    while True:
        try:
            now_ts = int(time.time())
            should_run = False
            with _get_conn() as conn:
                row = conn.execute("SELECT val FROM site_stats WHERE key = 'last_auto_refresh_ts'").fetchone()
                last_ts = int(row[0]) if row else 0
                if now_ts - last_ts >= 3600:
                    conn.execute(
                        "INSERT OR REPLACE INTO site_stats (key, val) VALUES ('last_auto_refresh_ts', ?)",
                        (now_ts,),
                    )
                    conn.commit()
                    should_run = True
            if should_run:
                if _refresh_lock.acquire(blocking=False):
                    try:
                        cached = _read_cache()
                        if not cached or (time.time() - cached.get("checked_ts", 0)) >= 3500:
                            _do_refresh_core()
                    finally:
                        _refresh_lock.release()
        except Exception:
            pass
        time.sleep(300)


threading.Thread(target=_auto_refresh_loop, daemon=True).start()
