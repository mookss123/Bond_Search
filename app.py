"""
Börse Frankfurt Bond Search
"""
import re
import calendar
import streamlit as st
import requests
import pandas as pd
import hashlib
from datetime import date, datetime, timedelta, timezone
from io import BytesIO
from urllib.parse import urlencode
from concurrent.futures import ThreadPoolExecutor, as_completed

# ── Constants ─────────────────────────────────────────────────────────────────
SALT       = "af5a8d16eb5dc49f8a72b26fd9185475c7a"
BASE_URL   = "https://api.live.deutsche-boerse.com"
TZ_OFFSET  = timezone(timedelta(hours=8))
MONTH_NAMES = ["Jan","Feb","Mar","Apr","May","Jun",
               "Jul","Aug","Sep","Oct","Nov","Dec"]
DISPLAY_COLS = [
    "ISIN", "名稱", "Last Price", "Price Date", "Coupon (%)", "Yield (%)",
    "Maturity Date", "First Interest Pay Date",
    "Interest Payment Cycle", "Coupon Months",
    "Issue Currency", "Min. Investment Amount", "Min. Tradeable Unit",
    "Subordinated", "Trading Model",
]

# ── API ───────────────────────────────────────────────────────────────────────
def _make_headers(full_url):
    now         = datetime.now(tz=TZ_OFFSET)
    client_date = now.strftime("%Y-%m-%dT%H:%M:%S+08:00")
    x_security  = hashlib.md5(now.strftime("%Y%m%d%H%M").encode()).hexdigest()
    x_traceid   = hashlib.md5((client_date + full_url + SALT).encode()).hexdigest()
    return {
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Origin": "https://live.deutsche-boerse.com",
        "Referer": "https://live.deutsche-boerse.com/",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "client-date": client_date,
        "x-security": x_security,
        "x-client-traceid": x_traceid,
        "content-type": "application/json",
    }

def _get(path, params, timeout=25):
    qs       = urlencode(params)
    full_url = f"{BASE_URL}{path}?{qs}" if qs else f"{BASE_URL}{path}"
    for attempt in range(2):
        try:
            r = requests.get(full_url, headers=_make_headers(full_url), timeout=timeout)
            r.raise_for_status()
            return r.json()
        except requests.exceptions.Timeout:
            if attempt == 1: raise
        except requests.exceptions.HTTPError as e:
            if e.response is not None and e.response.status_code == 500:
                return {}
            raise
    return {}

def advanced_search_bonds(payload: dict) -> dict:
    """POST /v1/search/bond_search - 進階篩選搜尋"""
    full_url = f"{BASE_URL}/v1/search/bond_search"
    for attempt in range(2):
        try:
            r = requests.post(full_url, json=payload,
                              headers=_make_headers(full_url), timeout=25)
            r.raise_for_status()
            return r.json()
        except requests.exceptions.Timeout:
            if attempt == 1: raise
    return {}

def search_bonds(query, page_size=50):
    """支援逗號分隔多個關鍵字，並行搜尋後合併去重"""
    terms = [q.strip() for q in query.replace("，",",").split(",") if q.strip()]
    if not terms:
        return {"result": [], "total": 0}

    def search_one(term, page_size):
        all_hits = []
        pages = (page_size + 49) // 50
        for page in range(1, pages + 1):
            raw = _get("/v1/global_search/pagedsearch/bond/en",
                       {"searchTerms": term, "page": page, "pageSize": 50})
            hits = raw.get("result") or raw.get("data") or []
            all_hits.extend(hits)
            total = raw.get("total") or 0
            if len(all_hits) >= total or len(all_hits) >= page_size or not hits:
                break
        return all_hits[:page_size]

    if len(terms) == 1:
        hits = search_one(terms[0], page_size)
    else:
        # 多關鍵字：並行搜尋，每個 term 各抓 page_size 筆
        all_hits = []
        seen_isins = set()
        with ThreadPoolExecutor(max_workers=min(len(terms), 5)) as ex:
            futures = {ex.submit(search_one, t, page_size): t for t in terms}
            for f in as_completed(futures):
                for bond in f.result():
                    isin = bond.get("isin","")
                    if isin and isin not in seen_isins:
                        seen_isins.add(isin)
                        all_hits.append(bond)
        hits = all_hits

    return {"result": hits, "total": len(hits)}

def get_master_data(isin):
    return _get("/v1/data/master_data_bond", {"isin": isin})

def get_trading_params(isin):
    return _get("/v1/data/frankfurt_trading_parameter", {"isin": isin})

def get_interest_widget(isin):
    return _get("/v1/data/interest_rate_widget", {"isin": isin})

def _price_history_api(isin, start, end, mic="XFRA"):
    """官網「歷史價格」表格的端點（含開高低收與成交量）"""
    return _get("/v1/data/price_history",
                {"isin": isin, "mic": mic, "minDate": start, "maxDate": end,
                 "cleanSplit": "false", "cleanPayout": "false",
                 "cleanSubscriptionRights": "false",
                 "limit": 500, "offset": 0}, timeout=25)

def _chart_history_api(isin, start, end, mic="XFRA"):
    """官網走勢圖的端點（每日收盤價）"""
    to_ts = lambda d, days: int(datetime.strptime(d, "%Y-%m-%d")
                                .replace(tzinfo=timezone.utc).timestamp()) + days*86400
    return _get("/v1/tradingview/lightweight/history/single",
                {"resolution": "D", "isKeepResolutionForLatestWeeksIfPossible": "false",
                 "from": to_ts(start, -1), "to": to_ts(end, 2),
                 "isBidAskPrice": "false", "symbols": f"{mic}:{isin}"}, timeout=25)

def _chart_rows(resp, start, end):
    """走勢圖格式 [{"quotes": {"timeValuePairs": [{"time", "value"}]}}] → [{"date", "close"}]"""
    by_date = {}
    for series in resp if isinstance(resp, list) else [resp]:
        quotes = series.get("quotes") if isinstance(series, dict) else None
        for q in (quotes or {}).get("timeValuePairs") or []:
            if q.get("time") is None or not q.get("value"): continue
            d = pd.Timestamp(q["time"], unit="s", tz="Europe/Berlin").strftime("%Y-%m-%d")
            if start <= d <= end: by_date[d] = q["value"]
    return [{"date": d, "close": c} for d, c in sorted(by_date.items())]

def get_price_history(isin, start, end, mic="XFRA"):
    """歷史價格。price_history 端點對許多債券回傳空資料，這時改用走勢圖端點"""
    err = None
    try:
        rows = _history_rows(_price_history_api(isin, start, end, mic))
        if rows: return {"data": rows}
    except Exception as e:
        err = e
    try:
        return {"data": _chart_rows(_chart_history_api(isin, start, end, mic), start, end)}
    except Exception as e:
        raise err or e

def _find_key(obj, needle, depth=0):
    """遞迴找第一個 key 名稱包含 needle（不分大小寫）且有值的欄位"""
    if depth > 5: return None
    if isinstance(obj, dict):
        for k, v in obj.items():
            if needle in str(k).lower() and v not in (None, "", [], {}):
                return v
        for v in obj.values():
            hit = _find_key(v, needle, depth+1)
            if hit is not None: return hit
    elif isinstance(obj, list):
        for v in obj:
            hit = _find_key(v, needle, depth+1)
            if hit is not None: return hit
    return None

PRICE_KEYS = ("lastPrice", "close", "closingPrice", "closingPricePrevTradingDay",
              "price", "bidPrice", "bid")

def _extract_price(obj, depth=0):
    """從任意回傳格式中找出第一個數字型價格"""
    if depth > 5: return None
    if isinstance(obj, dict):
        for k in PRICE_KEYS:
            v = obj.get(k)
            if isinstance(v, dict):            # e.g. {"value": 98.5}
                v = v.get("value") or v.get("price")
            try:
                f = float(v)
                if f > 0: return f
            except (TypeError, ValueError):
                pass
        for v in obj.values():
            hit = _extract_price(v, depth+1)
            if hit is not None: return hit
    elif isinstance(obj, list):
        for v in obj:
            hit = _extract_price(v, depth+1)
            if hit is not None: return hit
    return None

def _history_rows(data):
    """price_history 的列：原本在 data，若格式改了就找第一個含 close 的 list"""
    if not isinstance(data, dict): return []
    rows = data.get("data")
    if isinstance(rows, list) and rows: return rows
    for v in data.values():
        if isinstance(v, list) and v and isinstance(v[0], dict) and "close" in v[0]:
            return v
    return []

def _quote_date(resp):
    """從報價回傳中找報價時間（例如 timestampLastPrice），轉成 YYYY-MM-DD；
    找不到就用今天日期（報價是即時/延遲 15 分鐘的）"""
    for needle in ("timestamp", "time", "date"):
        v = _find_key(resp, needle)
        m = re.search(r"\d{4}-\d{2}-\d{2}", str(v)) if v is not None else None
        if m:
            return m.group(0)
        if isinstance(v, (int, float)) and v > 1e9:      # epoch 秒或毫秒
            ts = v / 1000 if v > 1e12 else v
            return datetime.fromtimestamp(ts, tz=TZ_OFFSET).strftime("%Y-%m-%d")
    return datetime.now(tz=TZ_OFFSET).strftime("%Y-%m-%d")

def get_last_price(isin):
    """回傳 (價格, 日期/來源)。
    依序嘗試：即時報價端點 → 近 10 天成交 → 近 120 天成交。
    債券在法蘭克福常常好幾週沒成交，只看 10 天就會是空的。"""
    errors = []
    for path in ("/v1/data/price_information/single", "/v1/data/quote_box/single"):
        try:
            resp = _get(path, {"isin": isin, "mic": "XFRA"}, timeout=15)
            p = _extract_price(resp)
            if p is not None:
                return p, _quote_date(resp)
        except Exception as e:
            errors.append(f"{path}: {e}")

    today = datetime.now(tz=TZ_OFFSET)
    end   = today.strftime("%Y-%m-%d")
    for days in (10, 120):
        start = (today - timedelta(days=days)).strftime("%Y-%m-%d")
        try:
            data = get_price_history(isin, start, end)
        except Exception as e:
            errors.append(f"price_history: {e}")
            break
        rows = [r for r in _history_rows(data) if r.get("close") not in (None, "")]
        if rows:
            latest = sorted(rows, key=lambda r: r.get("date",""), reverse=True)[0]
            return latest.get("close"), str(latest.get("date",""))[:10]
    return "—", ("; ".join(errors) if errors else "近 120 天無成交")

HIST_LOOKBACK = 30   # 指定日沒成交時，最多往前找幾天

def get_price_on(isin, day):
    """指定日的收盤價；當天沒成交就用之前最近一次。
    回傳 {"price", "date"}，或 {"error": 原因}"""
    try:
        data = get_price_history(isin,
                                 (day - timedelta(days=HIST_LOOKBACK)).strftime("%Y-%m-%d"),
                                 day.strftime("%Y-%m-%d"))
    except Exception:
        return {"error": "歷史價格載入失敗"}
    rows = [(str(r.get("date",""))[:10], _num(r.get("close"))) for r in _history_rows(data)]
    rows = [(d, c) for d, c in rows if c and d <= day.strftime("%Y-%m-%d")]
    if not rows: return {"error": f"{day} 前 {HIST_LOOKBACK} 天內查無成交價"}
    d, c = max(rows)
    return {"price": c, "date": d}

def subordinated_label(master, bond=None):
    """master_data 的 subordinated 欄位名稱可能變了：用模糊比對找"""
    v = _find_key(master, "subordinat")
    if v is None and bond is not None:
        v = _find_key(bond, "subordinat")
    if v is None: return "—"
    if isinstance(v, dict):
        v = v.get("translations",{}).get("en") or v.get("originalValue") or v.get("value")
    s = str(v).strip().lower()
    if s in ("true", "yes", "ja", "1", "y"):   return True
    if s in ("false", "no", "nein", "0", "n"): return False
    return str(v)

# ── Helpers ───────────────────────────────────────────────────────────────────
def _safe(d, *keys, default="—"):
    for k in keys:
        if not isinstance(d, dict): return default
        d = d.get(k)
        if d is None: return default
    return d if d not in (None,"",[],{}) else default

def _tr(field, default="—"):
    if isinstance(field, dict):
        return (field.get("translations",{}).get("en")
                or field.get("originalValue") or default)
    return str(field) if field not in (None,"") else default

def _name(bond):
    for key in ("name","instrumentName"):
        f = bond.get(key)
        if isinstance(f, dict):
            return f.get("translations",{}).get("en") or f.get("originalValue") or "—"
        if isinstance(f, str) and f: return f
    return "—"

def parse_maturity_year(query):
    m = re.search(r'\b\d{2}/(\d{2})\b', query)
    return (2000 + int(m.group(1))) if m else None

def calc_coupon_months(first_pay, cycle_en, cycle_orig):
    if not first_pay or first_pay == "—": return "—"
    try: month = int(str(first_pay)[5:7])
    except: return "—"
    cv = str(cycle_en).lower()
    if "monthly" in cv:     interval = 1
    elif "quarterly" in cv: interval = 3
    elif "semi" in cv:      interval = 6
    elif "annual" in cv:    interval = 12
    else:
        interval = {"1":12,"2":6,"3":3,"4":1}.get(str(cycle_orig).strip(), 0)
        if not interval: return f"({cycle_en or cycle_orig})"
    months = sorted({((month-1+i*interval)%12)+1 for i in range(12//interval)})
    return ", ".join(MONTH_NAMES[m-1] for m in months)

def fetch_bond_data(bond):
    """並行抓一個 ISIN 的所有基本資料"""
    isin = _safe(bond, "isin")
    res  = {}
    def call(name, fn):
        try:    res[name] = fn(isin)
        except Exception as e: res[name] = {"_error": str(e)}
    with ThreadPoolExecutor(max_workers=4) as ex:
        fs = [ex.submit(call, "master",   get_master_data),
              ex.submit(call, "trading",  get_trading_params),
              ex.submit(call, "interest", get_interest_widget),
              ex.submit(call, "price",    get_last_price)]
        for f in as_completed(fs): pass
    return isin, bond, res

def build_row(isin, bond, master, trading, interest, last_price):
    first_pay  = _safe(interest,"firstAnnualPayDate") or _safe(master,"firstAnnualPayDate")
    cycle_raw  = _safe(interest,"interestPaymentCycle",default={})
    cycle_en   = cycle_raw.get("translations",{}).get("en","") if isinstance(cycle_raw,dict) else ""
    cycle_orig = cycle_raw.get("originalValue","") if isinstance(cycle_raw,dict) else str(cycle_raw)
    # last_price 是 (price, date) tuple；舊格式或錯誤時是單值/dict
    price_date = "—"
    if isinstance(last_price, tuple):
        lp, price_date = last_price
    else:
        lp = last_price if not isinstance(last_price, dict) else "—"
    if lp == "—": price_date = "—"
    coupon = _safe(master,"cupon")
    try:    yld = round(float(coupon)/float(lp)*100, 4) if lp!="—" and coupon!="—" else "—"
    except: yld = "—"
    return {
        "ISIN":                    isin,
        "名稱":                    _name(bond),
        "Last Price":              lp,
        "Price Date":              price_date,
        "Coupon (%)":              coupon,
        "Yield (%)":               yld,
        "Maturity Date":           _safe(master,"maturity"),
        "First Interest Pay Date": first_pay,
        "Issue Date":              _safe(master,"issueDate"),
        "Interest Payment Cycle":  cycle_en or cycle_orig or "—",
        "Coupon Months":           calc_coupon_months(first_pay, cycle_en, cycle_orig),
        "Issue Currency":          _safe(master,"issueCurrency"),
        "Min. Investment Amount":  _safe(master,"minimumInvestmentAmount"),
        "Min. Tradeable Unit":     _safe(trading,"minimumTradableUnit"),
        "Subordinated":            subordinated_label(master, bond),
        "Trading Model":           _tr(_safe(trading,"tradingModel",default={})),
    }

# ── 購買試算 ──────────────────────────────────────────────────────────────────
def _num(v):
    """轉成 float；空值、「—」、NaN 都回傳 None"""
    try: f = float(v)
    except (TypeError, ValueError): return None
    return None if pd.isna(f) else f

def _to_date(v):
    try: return datetime.strptime(str(v)[:10], "%Y-%m-%d").date()
    except ValueError: return None

def _is_eom(d):
    return d.day == calendar.monthrange(d.year, d.month)[1]

def _shift_months(d, months, day):
    y, m = divmod(d.year*12 + d.month - 1 + months, 12)
    return date(y, m+1, min(day, calendar.monthrange(y, m+1)[1]))

def _uses_30_360(row):
    """USD 公司債/主權債慣例為 30/360；美國公債與其他幣別用 Act/Act"""
    return row.get("Issue Currency") == "USD" and not str(row.get("ISIN","")).startswith("US912")

def _accrual_years(start, end, period_start, period_end, freq, thirty360):
    """start→end 累積了幾年份的利息"""
    if end <= start: return 0.0
    if thirty360:
        d1 = min(start.day, 30)
        d2 = 30 if (end.day == 31 and d1 == 30) else end.day
        return ((end.year-start.year)*360 + (end.month-start.month)*30 + d2 - d1) / 360
    return (end - start).days / (period_end - period_start).days / freq

def coupon_plan(row, today):
    """推算配息時程。回傳 (起息日, 前手息年數, [(未來配息日, 該期利息年數)])；
    資料不足以推算時回傳 None"""
    months = [m for m in str(row.get("Coupon Months","")).split(", ") if m in MONTH_NAMES]
    first, mat = _to_date(row.get("First Interest Pay Date")), _to_date(row.get("Maturity Date"))
    issue = _to_date(row.get("Issue Date"))
    if not months or not (first or mat): return None
    freq, step = len(months), 12 // len(months)

    # 以到期日回推；到期日不在配息月份上時才改用首次配息日
    anchor = mat if mat and (not first or (mat.month-first.month) % step == 0) else first
    day    = 31 if _is_eom(anchor) and (not first or _is_eom(first)) else anchor.day
    grid   = lambda i: _shift_months(anchor, i*step, day)
    thirty = _uses_30_360(row)

    if first and today < first:            # 還沒配過第一次息：從發行日起算
        k = ((first.year-anchor.year)*12 + first.month-anchor.month) // step - 2
        while grid(k+1) < first - timedelta(days=10): k += 1
        start = issue or grid(k)
    else:
        k = ((today.year-anchor.year)*12 + today.month-anchor.month) // step + 1
        while grid(k) > today: k -= 1
        start = max(grid(k), issue) if issue else grid(k)

    accrued = _accrual_years(start, today, grid(k), grid(k+1), freq, thirty)

    flows = []
    if mat and mat > today:
        i, last = k, start
        while last < mat:
            lo, hi = grid(i), grid(i+1)
            end    = min(hi, mat)
            full   = last == lo and end == hi
            flows.append((end, 1/freq if full
                          else _accrual_years(last, end, lo, hi, freq, thirty)))
            i, last = i+1, end
    return min(start, today), accrued, flows

def solve_irr(cost, flows, today):
    """有效年利率（同 Excel XIRR）：讓未來現金流折現值等於成本"""
    if cost <= 0 or not flows: return None
    ts  = [((d-today).days/365, amt) for d, amt in flows]
    npv = lambda r: sum(amt/(1+r)**t for t, amt in ts) - cost
    lo, hi = -0.99, 10.0
    if npv(lo) < 0 or npv(hi) > 0: return None
    for _ in range(100):
        mid = (lo+hi)/2
        if npv(mid) > 0: lo = mid
        else:            hi = mid
    return (lo+hi)/2

def calc_position(row, face, price, slip_pct, today):
    """單筆試算。無法計算時回傳 {"error": 原因}"""
    if not price: return {"error": "沒有價格，請手動輸入"}
    mat = _to_date(row.get("Maturity Date"))
    if mat and mat <= today: return {"error": "已到期"}
    issue = _to_date(row.get("Issue Date"))
    if issue and issue > today: return {"error": f"{issue} 才發行"}
    coupon = _num(row.get("Coupon (%)"))
    rate, note = (coupon or 0)/100, ""
    if coupon is None: note = "查無票面利率，以零息計算"
    start, accrued_y, plan = None, 0.0, []
    if rate:
        res = coupon_plan(row, today)
        if res is None: return {"error": "缺少配息日期，無法推算前手息"}
        start, accrued_y, plan = res
    base    = face * price / 100
    slip    = base * slip_pct / 100
    accrued = face * rate * accrued_y
    total   = base + slip + accrued
    flows   = [(d, face*rate*y) for d, y in plan] + [(mat, face)] if mat else None
    irr     = solve_irr(total, flows, today) if flows else None
    return {"base": base, "slip": slip, "accrued": accrued, "total": total,
            "annual": face*rate, "cur_yield": face*rate/total*100,
            "ytm": irr*100 if irr is not None else None,
            "flows": flows, "start": start, "note": note}

def sum_positions(positions, today):
    """同幣別合計；有無到期日的債券時，到期殖利率為 None"""
    out = {k: sum(p[k] for p in positions) for k in ("base","slip","accrued","total","annual")}
    out["cur_yield"] = out["annual"]/out["total"]*100
    out["ytm"] = out["profit"] = out["return"] = None
    if all(p["flows"] for p in positions):
        flows = [f for p in positions for f in p["flows"]]
        irr   = solve_irr(out["total"], flows, today)
        out["ytm"]    = irr*100 if irr is not None else None
        out["profit"] = sum(a for _, a in flows) - out["total"]
        out["return"] = out["profit"]/out["total"]*100
    return out

def build_history_df(hist):
    rows = hist.get("data") or []
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows)
    df.rename(columns={"date":"Date","open":"Open","close":"Close",
                        "high":"High","low":"Low",
                        "turnoverPieces":"Volume","turnoverEuro":"Turnover(EUR)"},
              inplace=True)
    if "Date" in df.columns:
        df["Date"] = pd.to_datetime(df["Date"])
        df.sort_values("Date", ascending=False, inplace=True)
        df.reset_index(drop=True, inplace=True)
    return df

def to_excel(summary_df, history_dict):
    buf = BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as w:
        summary_df.to_excel(w, sheet_name="Summary", index=False)
        # 所有 Price History 合併成一個 Sheet，加 ISIN 欄位區分
        all_hist = []
        for key, hdf in history_dict.items():
            if hdf is not None and not hdf.empty:
                tmp = hdf.copy()
                # key 格式: "ISIN|start|end" 或 "ISIN"
                parts = key.split("|")
                tmp.insert(0, "ISIN", parts[0])
                if len(parts) >= 3:
                    tmp.insert(1, "Period", f"{parts[1]}~{parts[2]}" if parts[1]!=parts[2] else parts[1])
                all_hist.append(tmp)
        if all_hist:
            pd.concat(all_hist, ignore_index=True).to_excel(
                w, sheet_name="Price History", index=False)
    return buf.getvalue()

def parse_dates_input(text):
    """
    解析使用者輸入的日期，支援：
    - 單日：2023-10-20
    - 多日：2023-10-20, 2023-11-01
    - 區間：2023-10-20 ~ 2023-11-01
    回傳 list of (start, end) tuples
    """
    text = text.strip()
    if not text: return []
    results = []
    for part in text.replace("，",",").split(","):
        part = part.strip()
        if "~" in part:
            s, e = [x.strip() for x in part.split("~",1)]
            try:
                datetime.strptime(s,"%Y-%m-%d")
                datetime.strptime(e,"%Y-%m-%d")
                results.append((s, e))
            except: pass
        else:
            try:
                datetime.strptime(part,"%Y-%m-%d")
                results.append((part, part))
            except: pass
    return results

# ── UI ────────────────────────────────────────────────────────────────────────
st.set_page_config(page_title="Börse Frankfurt Bond Search",
                   page_icon="🏦", layout="wide")
st.title("🏦 Börse Frankfurt — Bond Search")
st.caption("資料來源：live.deutsche-boerse.com（延遲 ~15 分鐘）")

# ── API 偵錯（側邊欄）────────────────────────────────────────────────────────
with st.sidebar.expander("🔧 API 偵錯", expanded=False):
    st.caption("API 格式改變時用：輸入一個 ISIN，看各端點實際回傳什麼。")
    dbg_isin = st.text_input("ISIN", value="US049560BE44", key="dbg_isin")
    if st.button("測試", key="dbg_btn") and dbg_isin.strip():
        isin_d = dbg_isin.strip()
        today_d = datetime.now(tz=TZ_OFFSET)
        d_to    = today_d.strftime("%Y-%m-%d")
        d_from  = (today_d - timedelta(days=30)).strftime("%Y-%m-%d")
        q       = {"isin": isin_d, "mic": "XFRA"}
        probes = [
            ("master_data_bond",  lambda: get_master_data(isin_d)),
            ("price_information", lambda: _get("/v1/data/price_information/single", q)),
            ("quote_box",         lambda: _get("/v1/data/quote_box/single", q)),
            ("price_history（近 30 天）", lambda: _price_history_api(isin_d, d_from, d_to)),
            ("走勢圖（近 30 天）",        lambda: _chart_history_api(isin_d, d_from, d_to)),
            ("走勢圖（2023-10）",
             lambda: _chart_history_api(isin_d, "2023-10-01", "2023-10-31")),
        ]
        for label, fn in probes:
            st.markdown(f"**{label}**")
            try:
                st.json(fn(), expanded=False)
            except Exception as e:
                st.error(str(e))
        st.markdown("**解析結果**")
        st.write({"Last Price": get_last_price(isin_d),
                  "Subordinated": subordinated_label(get_master_data(isin_d))})

# Session state
for k, v in [("rows",[]), ("cart",[]), ("ph_cache",{}), ("ph_selected",[]),
             ("cart_inputs",{}), ("hist_prices",{}), ("cart_removed",None)]:
    if k not in st.session_state:
        st.session_state[k] = v

# ── 搜尋列 ───────────────────────────────────────────────────────────────────
search_mode = st.radio("搜尋模式", ["🔍 關鍵字搜尋", "⚙️ 進階條件搜尋"],
                        horizontal=True, label_visibility="collapsed")

if search_mode == "🔍 關鍵字搜尋":
    c1, c2, c3 = st.columns([4, 1, 1])
    with c1:
        query = st.text_input("搜尋",
            placeholder="單筆：EDF  |  多筆：United States, Saudi  |  年份：/55",
            label_visibility="collapsed")
    with c2:
        page_size = st.selectbox("最多筆數", [20,50,100,200,500,1000], index=1,
                                  label_visibility="collapsed")
    with c3:
        do_search = st.button("🔍 搜尋", type="primary", use_container_width=True)
    do_advanced = False

else:
    # ── 進階搜尋 ──────────────────────────────────────────────────────────
    with st.expander("⚙️ 進階搜尋條件", expanded=True):
        a1, a2, a3 = st.columns(3)
        with a1:
            adv_issuer = st.text_input("Issuer（可留空）",
                placeholder="e.g. Israel, Staat")
            adv_issuer_type = st.multiselect("Issuer Type",
                options=["GOVERNMENT_BOND","CORPORATE_BONDS","BANKS",
                         "STATE_OWNED_COMPANIES","STATES_AND_MUNICIPALITIES"],
                default=[],
                format_func=lambda x: {
                    "GOVERNMENT_BOND":          "🏛 Government Bond",
                    "CORPORATE_BONDS":          "🏢 Corporates",
                    "BANKS":                    "🏦 Banks",
                    "STATE_OWNED_COMPANIES":    "🏗 State Owned Companies",
                    "STATES_AND_MUNICIPALITIES":"🏙 States & Municipalities",
                }.get(x, x))
        with a2:
            adv_currency = st.multiselect("Currency",
                ["USD","EUR","GBP","JPY","CHF","AUD","CAD"], default=[])
            adv_interest_type = st.multiselect("Interest Type",
                options=["FIXED_INTEREST_RATE","VARIABLE_INTEREST_RATE","ZERO_COUPON"],
                default=[],
                format_func=lambda x: {
                    "FIXED_INTEREST_RATE":    "固定利率 (Fixed)",
                    "VARIABLE_INTEREST_RATE": "浮動利率 (Variable)",
                    "ZERO_COUPON":            "零息 (Zero Coupon)",
                }.get(x, x))
        with a3:
            adv_coupon_min = st.number_input("Coupon 最小 (%)", 0.0, 30.0, 0.0, 0.1)
            adv_coupon_max = st.number_input("Coupon 最大 (%)", 0.0, 30.0, 30.0, 0.1)

        b1, b2, b3 = st.columns(3)
        with b1:
            adv_mat_min = st.number_input("到期年份 最早", 2025, 2100, 2025, 1)
        with b2:
            adv_sub = st.selectbox("Subordinated",
                ["不限","否 (Non-sub)","是 (Sub)"])
            adv_limit = st.selectbox("最多筆數", [25,50,100,200,500], index=1)
        with b3:
            adv_sort = st.selectbox("排序依據",
                ["TURNOVER","COUPON","MATURITY_DATE"],
                format_func=lambda x: {
                    "TURNOVER":"成交量","COUPON":"票面利率","MATURITY_DATE":"到期日"
                }.get(x,x))

    c_search = st.columns([1,3])
    with c_search[0]:
        do_advanced = st.button("⚙️ 進階搜尋", type="primary", use_container_width=True)
    query     = ""
    page_size = adv_limit
    do_search = False

# ── 搜尋執行 ──────────────────────────────────────────────────────────────────
if (do_search and query.strip()) or do_advanced:
    st.session_state.ph_cache    = {}
    st.session_state.ph_selected = []
    with st.spinner("搜尋中..."):
        try:
            if do_advanced:
                # 組 POST payload
                payload = {
                    "lang": "en",
                    "limit": adv_limit,
                    "offset": 0,
                    "sorting": adv_sort,
                    "sortOrder": "DESC",
                    "issuers":      [adv_issuer.strip()] if adv_issuer.strip() else [],
                    "issuerTypes":  adv_issuer_type,
                    "bondTypes":    ["DB"],
                    "countries":    [],
                    "currencies":   adv_currency,
                    "interestTypes": adv_interest_type,
                    "segments":     [],
                    "couponMin":    adv_coupon_min,
                    "couponMax":    adv_coupon_max,
                    "maturityDateMin": adv_mat_min if adv_mat_min > 2025 else None,
                    "minimumInvestment": 1.7976931348623157e+308,
                    "termToMaturityMin": None,
                }
                if adv_sub == "否 (Non-sub)":
                    payload["subordinated"] = False
                elif adv_sub == "是 (Sub)":
                    payload["subordinated"] = True

                raw  = advanced_search_bonds(payload)
                # bond_search 回傳格式：嘗試各種可能的 key
                hits = (raw.get("bonds") or raw.get("result")
                        or raw.get("data") or raw.get("items") or [])
                # 如果還是空的，檢查是否有 total=0 的正常空結果
                if not hits and raw.get("total", -1) == 0:
                    hits = []
                elif not hits and raw:
                    # 回傳了某些東西但我們不認識格式，顯示 debug 訊息
                    st.info(f"API 回傳格式：{list(raw.keys())}")
            else:
                raw  = search_bonds(query.strip(), page_size=page_size)
                hits = raw.get("result") or raw.get("data") or []

            if not hits:
                st.warning("找不到結果")
                st.session_state.rows = []
            else:
                prog  = st.progress(0, text="載入資料...")
                rows  = []
                order = [_safe(b,"isin") for b in hits]
                done  = [0]
                with ThreadPoolExecutor(max_workers=5) as ex:
                    for f in as_completed({ex.submit(fetch_bond_data,b):b for b in hits}):
                        isin, bond, d = f.result()
                        lp = d.get("price","—")
                        if isinstance(lp, dict): lp = ("—", lp.get("_error","—"))
                        rows.append(build_row(
                            isin, bond,
                            d.get("master",{}), d.get("trading",{}),
                            d.get("interest",{}), lp))
                        done[0] += 1
                        prog.progress(done[0]/len(hits),
                                      text=f"載入中 {done[0]}/{len(hits)}")
                prog.empty()
                target_year = parse_maturity_year(query.strip())
                if target_year:
                    before = len(rows)
                    target_str = str(target_year)
                    rows = [r for r in rows
                            if str(r.get("Maturity Date","")).startswith(target_str)]
                    removed = before - len(rows)
                    st.session_state["maturity_msg"] = (
                        f"ℹ️ 已移除非 {target_year} 年到期結果（移除 {removed} 筆）"
                        if removed > 0 else "")
                else:
                    st.session_state["maturity_msg"] = ""
                rows.sort(key=lambda r: order.index(r["ISIN"]) if r["ISIN"] in order else 999)
                st.session_state.rows = rows
                st.rerun()
        except Exception as e:
            st.error(f"❌ 搜尋失敗：{e}")

# ── 結果顯示 ──────────────────────────────────────────────────────────────────
rows = st.session_state.rows
if rows:
    df_all = pd.DataFrame(rows)
    if st.session_state.get("maturity_msg"):
        st.caption(st.session_state["maturity_msg"])
    st.success(f"共載入 **{len(rows)}** 筆")

    # ── 篩選 ─────────────────────────────────────────────────────────────
    with st.expander("🔽 篩選條件", expanded=True):
        f1, f2, f3 = st.columns(3)
        with f1:
            all_cur = sorted(df_all["Issue Currency"].dropna().unique().tolist())
            sel_cur = st.multiselect("Issue Currency", all_cur, default=all_cur, key="f_cur")
        with f2:
            all_mo = []
            for cm in df_all["Coupon Months"].dropna():
                for m in str(cm).split(", "):
                    if m.strip() and m.strip()!="—" and m.strip() not in all_mo:
                        all_mo.append(m.strip())
            all_mo = sorted(all_mo, key=lambda x: MONTH_NAMES.index(x) if x in MONTH_NAMES else 99)
            sel_mo = st.multiselect("配息月份", all_mo, default=[], key="f_mo")
        with f3:
            v_c = pd.to_numeric(df_all["Coupon (%)"], errors="coerce").dropna()
            if not v_c.empty and v_c.min()<v_c.max():
                c_range = st.slider("Coupon (%) 範圍",
                    float(v_c.min()), float(v_c.max()),
                    (float(v_c.min()), float(v_c.max())),
                    step=0.1, format="%.1f%%", key="f_c")
            else:
                c_range = (0.0, 99.0)
        f4, f5, f6 = st.columns(3)
        with f4:
            sel_sub = st.radio("Subordinated",
                ["全部","❌ 否","✅ 是"], index=0, horizontal=True, key="f_sub")
        with f5:
            v_mia = pd.to_numeric(df_all["Min. Investment Amount"], errors="coerce").dropna()
            mia_limit = st.number_input("Min. Investment Amount 上限",
                min_value=0.0,
                max_value=float(v_mia.max()) if not v_mia.empty else 1e9,
                value=float(v_mia.max()) if not v_mia.empty else 1e9,
                step=1000.0, format="%.0f", key="f_mia") if not v_mia.empty else 1e9
        with f6:
            # Maturity Year 篩選
            all_years = sorted(set(
                int(str(m)[:4]) for m in df_all["Maturity Date"].dropna()
                if str(m) not in ("—","") and str(m)[:4].isdigit()
            ))
            sel_years = st.multiselect("到期年份 (Maturity Year)",
                options=all_years, default=[], key="f_year",
                placeholder="不限（留空=全部）")
        f7, f8, _ = st.columns(3)
        with f7:
            use_price = st.toggle("只看指定價格以下", value=False, key="f_price_on",
                help="開啟後，查不到價格的債券也會被隱藏")
        with f8:
            price_limit = st.number_input("Last Price 上限（元）",
                min_value=0.0, max_value=1000.0, value=97.0, step=0.5,
                format="%.2f", key="f_price", disabled=not use_price)

    # 套用篩選
    df = df_all.copy()
    if sel_cur: df = df[df["Issue Currency"].isin(sel_cur)]
    if sel_mo:
        df = df[df["Coupon Months"].apply(
            lambda cm: any(m in str(cm).split(", ") for m in sel_mo)
            if cm and cm!="—" else False)]
    df["_c"] = pd.to_numeric(df["Coupon (%)"], errors="coerce")
    df = df[df["_c"].between(c_range[0], c_range[1]) | df["_c"].isna()]
    if sel_sub=="❌ 否":
        df = df[df["Subordinated"].apply(
            lambda x: x is False or str(x).lower() in ("false","none","—","null"))]
    elif sel_sub=="✅ 是":
        df = df[df["Subordinated"].apply(lambda x: x is True or str(x).lower()=="true")]
    df["_m"] = pd.to_numeric(df["Min. Investment Amount"], errors="coerce")
    df = df[df["_m"].isna() | (df["_m"] <= mia_limit)]
    # Maturity Year 篩選
    if sel_years:
        df = df[df["Maturity Date"].apply(
            lambda m: str(m)[:4].isdigit() and int(str(m)[:4]) in sel_years
            if m and str(m) not in ("—","") else False)]
    # 價格上限篩選（含上限本身；無價格者排除）
    if use_price:
        df = df[pd.to_numeric(df["Last Price"], errors="coerce") <= price_limit]

    # 排序
    def sort_key(r):
        cm = str(r.get("Coupon Months",""))
        fm = cm.split(", ")[0] if cm and cm!="—" else "zzz"
        return (str(r.get("Issue Currency","zzz")),
                MONTH_NAMES.index(fm) if fm in MONTH_NAMES else 99,
                str(r.get("Maturity Date","9999")))
    df_sorted = pd.DataFrame(sorted(df.to_dict("records"), key=sort_key),
                             columns=df.columns)

    # toggle + 計數
    cart_isins = {r["ISIN"] for r in st.session_state.cart}
    col_a, col_b = st.columns([3,1])
    with col_a:
        st.caption(f"篩選後：**{len(df_sorted)}** 筆　|　購物車：**{len(cart_isins)}** 筆")
    with col_b:
        show_cart_only = st.toggle("只顯示打勾項目", value=False, key="cart_only")
    if show_cart_only and cart_isins:
        df_sorted = df_sorted[df_sorted["ISIN"].isin(cart_isins)]

    # ── 主表格 ───────────────────────────────────────────────────────────
    show_cols     = [c for c in DISPLAY_COLS if c in df_sorted.columns]
    no_isin_cols  = [c for c in show_cols if c != "ISIN"]
    widths        = [0.5, 1.5] + [2]*len(no_isin_cols)

    hdr = st.columns(widths)
    hdr[0].markdown("**🛒**")
    hdr[1].markdown("**ISIN**")
    for i, c in enumerate(no_isin_cols): hdr[i+2].markdown(f"**{c}**")
    st.markdown("---")

    seen_isins = set()
    for row_idx, row in enumerate(df_sorted.to_dict("records")):
        isin = row["ISIN"]
        if isin in seen_isins:
            continue  # 跳過重複
        seen_isins.add(isin)

        cb_key = f"bond_cart_cb_{isin}"
        if cb_key not in st.session_state:
            st.session_state[cb_key] = isin in cart_isins

        cols = st.columns(widths)
        checked = cols[0].checkbox("", key=cb_key, label_visibility="collapsed")

        if checked and isin not in cart_isins:
            st.session_state.cart.append(row); cart_isins.add(isin)
        elif not checked and isin in cart_isins:
            st.session_state.cart = [r for r in st.session_state.cart if r["ISIN"]!=isin]
            cart_isins.discard(isin)

        cols[1].write(isin)
        for i, c in enumerate(no_isin_cols):
            val = row.get(c,"—")
            if val is None or (isinstance(val,float) and pd.isna(val)): val="—"
            if isinstance(val, float):
                if c in ("Last Price",):          val = f"{val:.4f}"
                elif c in ("Coupon (%)","Yield (%)"): val = f"{val:.3f}%"
                elif c == "Min. Investment Amount":   val = f"{val:,.0f}"
                else:                                 val = str(val)
            cols[i+2].write(str(val))

    # ── Price History ─────────────────────────────────────────────────────
    st.divider()
    st.subheader("📈 Price History")

    names     = {r["ISIN"]: r["名稱"] for r in rows}
    isin_list = [r["ISIN"] for r in rows]

    # ── Excel 匯入 ISIN ───────────────────────────────────────────────────
    with st.expander("📂 從 Excel 匯入 ISIN", expanded=False):
        st.caption("Excel 格式：第一列為表頭，A 欄 = ISIN，B 欄 = Bond Name（可選）")
        uploaded = st.file_uploader("上傳 Excel", type=["xlsx","xls"],
                                    key="ph_excel_upload")
        if uploaded:
            try:
                df_upload = pd.read_excel(uploaded, header=0)
                # 第一欄當 ISIN，第二欄當名稱（如果有）
                isin_col = df_upload.columns[0]
                name_col = df_upload.columns[1] if len(df_upload.columns) > 1 else None
                imported_isins = [str(v).strip() for v in df_upload[isin_col].dropna()
                                  if str(v).strip()]
                if name_col is not None:
                    for i, row in df_upload.iterrows():
                        isin_val = str(row[isin_col]).strip()
                        name_val = str(row[name_col]).strip() if pd.notna(row[name_col]) else ""
                        if isin_val and isin_val not in names:
                            names[isin_val] = name_val
                # 合併進 isin_list（去重）
                new_isins = [i for i in imported_isins if i not in isin_list]
                if new_isins:
                    isin_list = isin_list + new_isins
                    st.success(f"✅ 匯入 {len(imported_isins)} 筆，其中 {len(new_isins)} 筆為新增")
                else:
                    st.info(f"匯入 {len(imported_isins)} 筆，已全部在列表中")
                # 自動帶入 ph_selected
                merged_upload = list(dict.fromkeys(
                    imported_isins + st.session_state.ph_selected))
                st.session_state.ph_selected = merged_upload
                st.session_state["ph_ms"] = [i for i in merged_upload if i in isin_list]
            except Exception as e:
                st.error(f"讀取失敗：{e}")

    # 購物車自動帶入
    cart_list = [r["ISIN"] for r in st.session_state.cart if r["ISIN"] in isin_list]
    prev_sel  = [i for i in st.session_state.ph_selected if i in isin_list]
    if set(cart_list) - set(prev_sel):
        merged = list(dict.fromkeys(cart_list + prev_sel))
        st.session_state.ph_selected = merged
        st.session_state["ph_ms"] = merged

    ph_selected = st.multiselect(
        "選擇要查看的債券",
        options=isin_list,
        default=[i for i in st.session_state.ph_selected if i in isin_list],
        format_func=lambda x: f"{x} — {names.get(x,'')}",
        key="ph_ms",
    )
    st.session_state.ph_selected = ph_selected

    # 日期輸入
    st.caption("輸入日期（支援：單日 `2023-10-20`、多日 `2023-10-20, 2023-11-01`、區間 `2023-10-20 ~ 2023-11-01`）")
    date_input_str = st.text_input("日期", placeholder="2023-10-20, 2023-11-01  或  2023-10-01 ~ 2023-12-31",
                                   label_visibility="collapsed", key="ph_dates")
    date_ranges = parse_dates_input(date_input_str)

    if ph_selected and date_ranges:
        if st.button("📥 載入 Price History", type="primary"):
            prog2 = st.progress(0, text="載入中...")
            tasks = [(isin, s, e) for isin in ph_selected for s, e in date_ranges]
            done2 = [0]

            def load_hist(isin, start, end):
                try:
                    hist = get_price_history(isin, start, end)
                    return isin, start, end, build_history_df(hist), None
                except Exception as ex:
                    return isin, start, end, pd.DataFrame(), str(ex)

            with ThreadPoolExecutor(max_workers=4) as ex:
                futs = {ex.submit(load_hist, *t): t for t in tasks}
                for f in as_completed(futs):
                    isin, start, end, hdf, err = f.result()
                    key = f"{isin}|{start}|{end}"
                    st.session_state.ph_cache[key] = hdf
                    done2[0] += 1
                    prog2.progress(done2[0]/len(tasks),
                                   text=f"載入中 {done2[0]}/{len(tasks)}")
                    if err and "timeout" in err.lower():
                        st.warning(f"{isin} 逾時")
            prog2.empty()

    # 顯示結果
    for isin in ph_selected:
        name = names.get(isin, isin)
        isin_keys = [(k, *k.split("|")[1:]) for k in st.session_state.ph_cache
                     if k.startswith(f"{isin}|")]
        if not isin_keys: continue

        with st.expander(f"**{name}** `{isin}`", expanded=True):
            for key, start, end in sorted(isin_keys, key=lambda x: x[1]):
                hdf = st.session_state.ph_cache[key]
                is_single = start == end
                label = start if is_single else f"{start} ～ {end}"

                if hdf.empty:
                    st.info(f"{label}：無資料")
                    continue

                if is_single:
                    # 單日：metric 顯示
                    close_val = hdf.iloc[0]["Close"] if "Close" in hdf.columns else "—"
                    actual_date = hdf.iloc[0]["Date"].strftime("%Y-%m-%d") if "Date" in hdf.columns else start
                    c1, c2 = st.columns(2)
                    c1.metric("📅 日期", actual_date)
                    c2.metric("💰 Close Price", f"{close_val:.4f}" if isinstance(close_val, float) else close_val)
                else:
                    # 區間：折線圖 + 表格
                    st.markdown(f"**{label}**　共 {len(hdf)} 筆")
                    if "Close" in hdf.columns and "Date" in hdf.columns:
                        st.line_chart(hdf.sort_values("Date").set_index("Date")[["Close"]], height=200)
                    st.dataframe(hdf, use_container_width=True, hide_index=True)

# ── 購物車 ────────────────────────────────────────────────────────────────────
st.divider()
st.subheader("🛒 購物車")
cart = st.session_state.cart

def remove_from_cart(isin):
    ss  = st.session_state
    idx = next((i for i, r in enumerate(ss.cart) if r["ISIN"] == isin), None)
    if idx is None: return
    # 留一份最後移除的項目（含面額、價格）供復原
    ss.cart_removed = {"row": ss.cart[idx], "idx": idx, "inputs": ss.cart_inputs.pop(isin, {})}
    ss.cart = ss.cart[:idx] + ss.cart[idx+1:]
    ss[f"bond_cart_cb_{isin}"] = False      # 取消上方勾選，否則重跑時會被加回來
    for k in list(ss.keys()):
        if str(k).startswith((f"calc_face_{isin}", f"calc_price_{isin}")): del ss[k]

def undo_remove():
    ss, last = st.session_state, st.session_state.cart_removed
    ss.cart_removed = None
    if not last: return
    isin = last["row"]["ISIN"]
    if any(r["ISIN"] == isin for r in ss.cart): return
    ss.cart = ss.cart[:last["idx"]] + [last["row"]] + ss.cart[last["idx"]:]
    ss.cart_inputs[isin] = last["inputs"]
    ss[f"bond_cart_cb_{isin}"] = True

removed = st.session_state.cart_removed
if removed and all(r["ISIN"] != removed["row"]["ISIN"] for r in cart):
    u1, u2 = st.columns([4,1])
    u1.info(f"已移除 {removed['row']['名稱']}（{removed['row']['ISIN']}）")
    u2.button("↩️ 復原", key="cart_undo", on_click=undo_remove, use_container_width=True)

if not cart:
    st.caption("尚未加入任何債券，在上方表格打勾即可加入。")
else:
    st.success(f"已選 **{len(cart)}** 筆")
    cart_df = pd.DataFrame(cart)
    show_c  = [c for c in DISPLAY_COLS if c in cart_df.columns]
    st.dataframe(cart_df[show_c], use_container_width=True, hide_index=True,
                 column_config={
                     "Last Price": st.column_config.NumberColumn(format="%.4f"),
                     "Coupon (%)": st.column_config.NumberColumn(format="%.3f%%"),
                     "Yield (%)":  st.column_config.NumberColumn(format="%.4f%%"),
                 })

    # ── 購買試算 ─────────────────────────────────────────────────────────
    today = datetime.now(tz=TZ_OFFSET).date()
    st.markdown("#### 🧮 購買試算")
    s1, s2, s3 = st.columns([1, 1.6, 2.4])
    with s1:
        slip_pct = st.number_input("台灣滑價 (%)", 0.0, 20.0, 3.0, 0.1, key="slip_pct")
    with s2:
        hist_day = st.date_input("歷史價格日期（留空 = 最新價格）", value=None,
                                 min_value=date(2000,1,1), max_value=today,
                                 format="YYYY/MM/DD", key="hist_day")
    with s3:
        as_of = st.toggle("前手息、殖利率也以該日為購買日", value=True, key="hist_as_of",
                          disabled=not hist_day,
                          help="關閉時只有價格用歷史日期，前手息與殖利率仍以今天計算")
    buy_day = hist_day if hist_day and as_of else today

    # 選了歷史日期：一次抓購物車全部債券的價格（抓過的會記住）
    hist_prices = st.session_state.hist_prices
    if hist_day:
        need = [r["ISIN"] for r in cart if (r["ISIN"], hist_day) not in hist_prices]
        if need:
            with st.spinner(f"載入 {hist_day} 的價格..."):
                with ThreadPoolExecutor(max_workers=5) as ex:
                    for isin, res in zip(need, ex.map(lambda i: get_price_on(i, hist_day), need)):
                        hist_prices[(isin, hist_day)] = res
        failed = [r["ISIN"] for r in cart if "error" in hist_prices[(r["ISIN"], hist_day)]]
        if failed:
            def retry_hist(isins, day):
                for i in isins:
                    st.session_state.hist_prices.pop((i, day), None)
                    if st.session_state.get(f"calc_price_{i}_{day}") is None:
                        st.session_state.pop(f"calc_price_{i}_{day}", None)
                        st.session_state.cart_inputs.get(i, {}).get("prices", {}).pop(str(day), None)
            w1, w2 = st.columns([4,1])
            w1.warning(f"有 {len(failed)} 筆抓不到 {hist_day} 的價格，可手動輸入。")
            w2.button("🔄 重新抓取", on_click=retry_hist, args=(failed, hist_day),
                      use_container_width=True)
    st.caption(f"價格：**{hist_day or '最新'}**　|　購買日：**{buy_day}**。"
               f"真實成本 = 面額×價格 + 滑價（價格的 {slip_pct:g}%）+ 前手息。"
               "價格可改成券商報價（若報價已含滑價，請把滑價設為 0）。")

    calc_w   = [3, 1.7, 1.4, 1.5, 1.3, 1.3, 1.6, 1.4, 1.2, 1.2, 0.7]
    calc_hdr = ["債券", "面額", "價格", "債券成本", "滑價", "前手息",
                "真實成本", "年息", "年殖利率", "到期殖利率", "移除"]
    for col, h in zip(st.columns(calc_w), calc_hdr): col.markdown(f"**{h}**")

    inputs    = st.session_state.cart_inputs      # 自行保存，避免重新搜尋後輸入值消失
    positions = {}
    calc_rows = []
    for r in cart:
        isin  = r["ISIN"]
        saved = inputs.setdefault(isin, {})
        # 每個日期各自記住價格，切換日期不會互相覆蓋
        hist      = hist_prices[(isin, hist_day)] if hist_day else None
        basis     = str(hist_day) if hist_day else "latest"
        prices    = saved.setdefault("prices", {})
        price_key = f"calc_price_{isin}" + (f"_{hist_day}" if hist_day else "")
        if f"calc_face_{isin}" not in st.session_state:
            st.session_state[f"calc_face_{isin}"] = saved.get("face", 0.0)
        if price_key not in st.session_state:
            default = hist.get("price") if hist else _num(r.get("Last Price"))
            st.session_state[price_key] = prices.get(basis, default)
        cur  = str(r.get("Issue Currency","—"))
        mini = _num(r.get("Min. Investment Amount"))
        cols = st.columns(calc_w)
        cols[0].markdown(f"{r['名稱']}  \n`{isin}` {cur}"
                         + (f"・最低 {mini:,.0f}" if mini else ""))
        cols[10].button("🗑️", key=f"cart_rm_{isin}", type="tertiary", help="從購物車移除這筆",
                        on_click=remove_from_cart, args=(isin,))
        face  = cols[1].number_input("面額", min_value=0.0, step=1000.0, format="%.0f",
                                     key=f"calc_face_{isin}", label_visibility="collapsed")
        price = cols[2].number_input("價格", min_value=0.0, step=0.1, format="%.3f",
                                     key=price_key, label_visibility="collapsed")
        saved["face"], prices[basis] = face, price
        if hist:
            price_day = hist.get("date") if price == hist.get("price") else None
            cols[2].caption("手動輸入" if price and not price_day
                            else f"{price_day} 收盤" if price_day else hist["error"])
        else:
            price_day = r.get("Price Date") if price == _num(r.get("Last Price")) else None
        extra = {"ISIN": isin, "購買日": str(buy_day), "面額": face or None,
                 "試算價格": price, "試算價格日期": price_day or "手動輸入" if price else None}
        if face:
            pos = calc_position(r, face, price, slip_pct, buy_day)
            if "error" in pos:
                cols[3].markdown(f"⚠️ {pos['error']}")
            else:
                positions.setdefault(cur, []).append(pos)
                for col, k in zip(cols[3:8], ("base","slip","accrued","total","annual")):
                    col.write(f"{pos[k]:,.2f}")
                for col, k in zip(cols[8:10], ("cur_yield","ytm")):
                    col.write("—" if pos[k] is None else f"{pos[k]:.2f}%")
                msgs = [pos["note"]] if pos["note"] else []
                if mini and face < mini: msgs.append(f"面額低於最低投資額 {mini:,.0f}")
                if pos["start"]: msgs.append(f"前手息自 {pos['start']} 起算")
                if msgs: cols[0].caption("；".join(msgs))
                extra.update({"債券成本": pos["base"], "滑價": pos["slip"], "前手息": pos["accrued"],
                              "真實成本": pos["total"], "年息": pos["annual"],
                              "年殖利率 (%)": pos["cur_yield"], "到期殖利率 (%)": pos["ytm"]})
        calc_rows.append(extra)

    n_calc = sum(len(v) for v in positions.values())
    if not n_calc:
        st.info("在上方輸入面額，就會計算成本與總和。")
    else:
        st.markdown("#### 💰 總和")
        n_face = sum(1 for e in calc_rows if e["面額"])
        if n_face > n_calc:
            st.warning(f"有 {n_face-n_calc} 筆無法計算，未計入總和。")
        if len(positions) > 1:
            st.caption("不同幣別分開加總，未做匯率換算。")
        for cur, plist in positions.items():
            t  = sum_positions(plist, buy_day)
            pc = lambda v: "—" if v is None else f"{v:.2f}%"
            m  = st.columns(5)
            m[0].metric(f"總成本 ({cur})", f"{t['total']:,.2f}")
            m[1].metric(f"總年息 ({cur})", f"{t['annual']:,.2f}")
            m[2].metric("總年殖利率", pc(t["cur_yield"]), help="總年息 ÷ 總成本")
            m[3].metric("總到期殖利率（年化）", pc(t["ytm"]),
                        help="持有到期、含所有利息與到期還本的年化報酬率（同 Excel XIRR）")
            m[4].metric("持有到期總報酬率", pc(t["return"]),
                        help="（全部利息 + 到期還本 − 總成本）÷ 總成本，未年化")
            st.caption(f"{cur}：債券成本 {t['base']:,.2f} + 滑價 {t['slip']:,.2f}"
                       f" + 前手息 {t['accrued']:,.2f}")

    export_df = cart_df[show_c].merge(pd.DataFrame(calc_rows), on="ISIN", how="left")
    ts = datetime.today().strftime("%Y%m%d_%H%M")
    ca, cb, cc, _ = st.columns([2,2,2,2])
    with ca:
        st.download_button("⬇️ CSV",
            data=export_df.to_csv(index=False).encode("utf-8-sig"),
            file_name=f"cart_{ts}.csv", mime="text/csv",
            type="primary", use_container_width=True)
    with cb:
        h_dfs = {k.split("|")[0]: v
                 for k, v in st.session_state.ph_cache.items()
                 if not v.empty}
        st.download_button("⬇️ Excel（含 Price History）",
            data=to_excel(export_df, h_dfs),
            file_name=f"cart_{ts}.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            use_container_width=True)
    with cc:
        def clear_cart():
            # 一併取消上方表格的勾選，否則重跑時會立刻被加回來
            for k in list(st.session_state.keys()):
                if str(k).startswith("bond_cart_cb_"): st.session_state[k] = False
                elif str(k).startswith(("calc_face_", "calc_price_")): del st.session_state[k]
            st.session_state.cart = []
            st.session_state.cart_inputs = {}
            st.session_state.cart_removed = None
        st.button("🗑️ 清空購物車", use_container_width=True, on_click=clear_cart)
