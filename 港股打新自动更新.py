# -*- coding: utf-8 -*-
"""
港股打新自动更新（自包含单文件）
  1) 读取港交所披露易「新上市」公告，解析招股与配发结果
  2) 抓取华富财经《新股情報》孖展明细与超购倍数
  3) 八维自动打分，输出成色分 / 入场分 / 中签率预测
  4) 历史库：近 14 个月已上市新股的首日表现、保荐人战绩、破发率等
  5) 生成单文件看板「港股打新自动评分台.html」与数据文件

用法：
  python3 港股打新自动更新.py [回溯天数=45] [历史月数=0]
  # 历史月数 > 0 时先重建历史库（较慢，约十余分钟）；

依赖：pdfplumber
"""
import datetime
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

# -*- coding: utf-8 -*-
"""
港股打新自动数据引擎 v3
数据源1：香港交易所披露易（HKEXnews）标题搜索服务
  分类：公告及通告 > 新上市（上市發行人/新申請人）= t1code=10000 & t2Gcode=5
  识别「全球發售」（招股公告）与「最終發售價及配發結果公告」，下载 PDF 抽取字段
数据源2：华富财经《新股情報》每日孖展稿（逐家券商借出明细 + 超购倍数，为主）
         兜底：智通财经《新股孖展统计》合计口径
输出：hk_ipo_data.json（含自动八维评分 + 中签率预测所需字段）
"""
import datetime
import json
import os
import re
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = "https://www1.hkexnews.hk"
SEARCH = BASE + "/search/titleSearchServlet.do"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
HDR = {"User-Agent": UA, "Referer": "https://www1.hkexnews.hk/search/titlesearch.xhtml"}
CACHE_DIR = "/tmp/hkipo_pdf"

# ---------------------------------------------------------------- 名单库

# 一线保荐人：国际顶级投行 + 中资头部券商（定价能力、项目质量与护盘意愿较强）
FIRST_TIER_SPONSORS = [
    "中金", "中國國際金融", "中国国际金融", "中信里昂", "中信", "華泰", "华泰", "摩根士丹利", "Morgan Stanley", "大摩",
    "高盛", "Goldman", "瑞銀", "瑞银", "UBS", "美銀", "美银", "J.P. Morgan",
    "JPMorgan", "小摩", "摩根大通", "招銀國際", "招银国际", "海通國際", "海通国际",
    "建銀國際", "建银国际", "中信建投", "瑞信", "滙豐", "汇丰", "HSBC",
    "花旗", "Citi", "Citigroup", "德意志", "里昂", "CLSA", "中銀國際", "中银国际",
    "美林", "美林證券", "Merrill",
]
# 二线保荐人：中资与本地主流券商
SECOND_TIER_SPONSORS = [
    "中銀", "中银", "工銀", "工银", "交銀", "交银", "農銀", "农银", "光大",
    "國泰君安", "国泰君安", "海通", "招商", "東方", "东方", "廣發", "广发",
    "申萬", "申万", "興證", "兴证", "天風", "天风", "國信", "国信", "平安",
    "渣打", "星展", "DBS", "大和", "Daiwa", "野村", "Nomura", "麥格理", "麦格理",
    "Macquarie", "巴克萊", "巴克莱", "法巴", "東方匯理", "CICC",
    "中國銀河", "中国银河", "國金", "国金",
]
# 明星基石（主权基金 / 顶级资管 / 产业资本 / 头部私募）
STAR_CORNERSTONES = [
    "高瓴", "Hillhouse", "红杉", "红杉资本", "Sequoia", "淡马锡", "Temasek",
    "新加坡政府投资", "GIC", "中信", "CITIC", "中信建投", "中信资本",
    "贝莱德", "BlackRock", "瑞银", "UBS", "摩根大通", "JPMorgan", "J.P. Morgan",
    "卡塔尔投资局", "Qatar", "腾讯", "Tencent", "易方达", "高毅", "博裕", "Boyu",
    "奥博", "OrbiMed", "睿远", "正心谷", "汉康", "真脉", "泰康", "平安",
    "招银", "中投", "CIC", "社保", "富达", "Fidelity", "奔驰", "比亚迪",
    "阿里", "Alibaba", "Baillie", "景林", "礼来", "Lilly", "诺和", "Novo",
    "国家集成电路", "国调基金", "国新", "中金资本", "红杉中国", "IDG",
    "MSDC", "GIC Pte", "云锋", "春华", "中信证券",
]
# 热门赛道关键词（按公告业务与公司名做赛道热度判定）
HOT_SECTORS = [
    ("AI·算力", ["人工智能", "AI", "算力", "大模型", "算法", "机器视觉", "智能"]),
    ("半导体", ["半导体", "芯片", "晶圓", "晶圆", "封裝", "封装", "集成电路", "SoC", "存儲", "存储", "光刻"]),
    ("机器人", ["机器人", "機械人", "智能制造", "无人机", "無人機", "自动驾驶", "自動駕駛"]),
    ("创新药·生物", ["创新药", "創新藥", "生物", "医药", "醫藥", "药物", "藥物", "临床", "臨床", "制药", "製藥", "诊断", "診斷", "医疗器械", "疫苗"]),
    ("新能源·储能", ["储能", "儲能", "新能源", "光伏", "锂", "鋰", "电池", "電池", "氢能", "氫能", "风电", "風電"]),
    ("消费·餐饮", ["餐饮", "餐飲", "食品", "茶饮", "茶飲", "零售", "消费", "消費", "服装", "服裝"]),
]
COLD_SECTORS = [
    ("物管·内房", ["物业", "物業", "地产", "地產", "房企", "房產"]),
    ("传统制造", ["建材", "化工", "造纸", "造紙", "纺织", "紡織", "钢铁", "鋼鐵"]),
]

EXCHANGE_BODIES = [
    "香港交易及結算所有限公司", "香港聯合交易所有限公司", "香港中央結算有限公司",
    "香港交易及结算所有限公司", "香港联合交易所有限公司", "香港中央结算有限公司",
]

ZT_HOME = "https://www.zhitongcaijing.com"


# ---------------------------------------------------------------- 网络

_BJ = datetime.timezone(datetime.timedelta(hours=8))


def _bj_now():
    """北京时间字符串（云端 runner 为 UTC，统一按 UTC+8，避免页面日期比真实晚一天）。"""
    return datetime.datetime.now(_BJ).strftime("%Y-%m-%d %H:%M")


def _bj_today():
    """北京时间的今天（暗盘状态与窗口判定同用，避免 UTC 日期偏一天）。"""
    return datetime.datetime.now(_BJ).date()


def _get(url, timeout=45, retries=3):
    last = None
    for i in range(retries):
        try:
            req = urllib.request.Request(url, headers=HDR)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa
            last = e
            time.sleep(1.5 * (i + 1))
    raise last


def fetch_announcements(days=45, rows=400):
    today = _bj_today()
    frm = (today - datetime.timedelta(days=days)).strftime("%Y%m%d")
    to = today.strftime("%Y%m%d")
    q = {
        "sortDir": "0", "sortByOptions": "DateTime", "category": "0",
        "market": "SEHK", "stockId": "-1", "documentType": "-1",
        "fromDate": frm, "toDate": to, "searchType": "1",
        "rowRange": str(rows), "lang": "zh",
        "t1code": "10000", "t2Gcode": "5", "t2code": "-2",
    }
    raw = _get(SEARCH + "?" + urllib.parse.urlencode(q)).decode("utf-8", "ignore")
    j = json.loads(raw)
    res = j.get("result")
    arr = json.loads(res) if res and res != "null" else []
    out = []
    for x in arr:
        title = re.sub(r"<[^>]+>", "", x.get("TITLE", "") or "").strip()
        code = (x.get("STOCK_CODE", "") or "").split("<br/>")[0].strip()
        name = (x.get("STOCK_NAME", "") or "").split("<br/>")[0].strip()
        link = x.get("FILE_LINK", "") or ""
        out.append({
            "code": code, "name": name, "title": title,
            "date": x.get("DATE_TIME", ""),
            "link": BASE + link if link.startswith("/") else link,
        })
    return out


def fetch_margin(max_articles=8):
    """抓取智通财经《新股孖展统计》最近数篇，汇总 {代码或名称: 孖展信息}。
    该栏目为每日滚动汇总，口径为「主要券商合计借出的孖展额 ÷ 公开发售集资额」。"""
    out = {}
    arts = []
    for pg in (1, 2):
        try:
            html = _get(ZT_HOME + "?index=xingu&page=%d" % pg, timeout=30).decode("utf-8", "ignore")
        except Exception:
            continue
        for m in re.finditer(r'<a[^>]*href="(/content/detail/\d+\.html)"[^>]*>(.*?)</a>', html, re.S):
            if "新股孖展统计" in m.group(2):
                arts.append((m.group(1), re.sub(r"<[^>]+>", " ", m.group(2))))
    seen = set()
    for path, blk in arts[:max_articles]:
        if path in seen:
            continue
        seen.add(path)
        dm = re.search(r"(\d{1,2})月(\d{1,2})日", blk)
        date = dm.group(0) if dm else ""
        try:
            art = _get(ZT_HOME + path, timeout=30).decode("utf-8", "ignore")
        except Exception:
            continue
        txt = re.sub(r"<script.*?</script>", " ", art, flags=re.S)
        txt = re.sub(r"<style.*?</style>", " ", txt, flags=re.S)
        txt = re.sub(r"<[^>]+>", " ", txt)
        txt = re.sub(r"\s+", " ", txt)
        i = txt.find("新股孖展统计")
        seg = txt[i:i + 1600] if i >= 0 else txt[:1600]
        for part in re.split(r"[；;。]", seg):
            m = re.search(r"为(.{2,24}?)(?:[（(](\d{3,5})[）)])?借出([\d,]+\.?\d*)(亿|万)?港元", part)
            if not m:
                continue
            name = m.group(1).strip()
            code = m.group(2)
            amt = float(m.group(3).replace(",", ""))
            unit = m.group(4) or ""
            amount_yi = amt if unit == "亿" else (amt / 1e4 if unit == "万" else None)
            mt = re.search(r"(?:超购逾|超额认购|超购逾|認購|认购|超购)([\d,]+\.?\d*)倍", part)
            times = float(mt.group(1).replace(",", "")) if mt else None
            key = code or name
            rec = {"name": name, "times": times,
                   "amount_yi": (round(amount_yi, 4) if amount_yi is not None else None),
                   "date": date, "raw": part.strip()[:120]}
            if key not in out or (times or 0) >= (out[key].get("times") or 0):
                out[key] = rec
    return out


# ---------------------------------------------------------------- 孖展：华富财经逐家明细

QUAM_SEARCH = "https://www.quamnet.com/api/v1/search/results/web"
QUAM_HDR = {"User-Agent": UA, "Accept": "application/json",
            "Content-Type": "application/json", "Referer": "https://www.quamnet.com/"}

# 华富《新股情報》孖展明细里会出现的券商（繁体）
BROKER_NAMES = [
    "輝立", "富途", "盈立", "耀才", "華盛", "信誠", "艾德", "老虎", "華泰",
    "中銀", "匯豐", "恒生", "渣打", "星展", "大新", "東亞", "國泰君安",
    "交銀", "招商", "海通", "廣發", "申萬", "建銀", "工銀", "長橋", "微牛",
    "尊嘉", "華富", "盈透", "利弗莫爾", "華贏", "uSmart", "致富", "時富",
]

_MG_BLOCK = re.compile(
    r"([^\s，。；:：（）()]{2,10}?)\s*\((\d{5})\)\s*券商\s*孖展\(億港元\)\s*息率\(%\)"
    r"(.*?)共[:：]\s*([\d,.]+)\s*集資額[:：]\s*([\d,.]+)\s*認購[:：]\s*([^\s#]+)")


def _hf_text(b):
    b = (b or "").replace("&lt;", "<").replace("&gt;", ">")
    b = b.replace("&nbsp;", " ").replace("&amp;", "&")
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", b)).strip()


def _sub_times(s):
    s = s or ""
    m = re.search(r"([\d,]+\.?\d*)\s*倍", s)
    if m:
        return float(m.group(1).replace(",", ""))
    if "未足額" in s or "未足额" in s:
        return 0.0
    if "足額" in s or "足额" in s or "超購" in s or "超购" in s:
        return 1.0
    return None


def fetch_margin_hf(limit=60, retries=3):
    """抓取华富财经《新股情報》孖展稿，解析逐家券商借出明细。
    返回 {5位代码: {name,date,times,total_yi,amount_yi,brokers{券商:億},other_yi,n_brokers}}，
    每只标的取最新一篇稿件。"""
    body = json.dumps({"keyword": "孖展", "limit": limit}).encode("utf-8")
    d = None
    last = None
    for i in range(retries):
        try:
            req = urllib.request.Request(QUAM_SEARCH, data=body, headers=QUAM_HDR)
            raw = urllib.request.urlopen(req, timeout=40).read().decode("utf-8", "ignore")
            d = json.loads(raw)
            break
        except Exception as e:  # noqa
            last = e
            time.sleep(1.8 * (i + 1))
    if d is None:
        raise last
    out = {}
    for a in d.get("items", []):
        dt = a.get("published_at") or ""
        txt = _hf_text(a.get("body"))
        for m in _MG_BLOCK.finditer(txt):
            name, code, rows, total, fund, sub = m.groups()
            br = {}
            for bm in re.finditer(r"([\u4e00-\u9fa5A-Za-z]{2,6})\s+(\d+\.?\d*)\s+\d+\.?\d*", rows):
                nm, v = bm.group(1), float(bm.group(2))
                if nm in BROKER_NAMES:
                    br[nm] = round(v, 4)
            og = re.search(r"其他總和\s+([\d.]+)", rows)
            prev = out.get(code)
            if prev and (prev.get("date") or "") >= dt:
                continue
            tot = round(float(total.replace(",", "")), 4)
            out[code] = {
                "source": "华富财经《新股情報》",
                "name": name, "date": dt,
                "times": _sub_times(sub),
                "amount_yi": tot, "total_yi": tot,
                "fund_yi": fund, "sub_raw": sub,
                "brokers": br, "n_brokers": len(br),
                "other_yi": (round(float(og.group(1)), 4) if og else None),
            }
    return out


# ---------------------------------------------------------------- PDF 解析

IPO_OFFER_KEYS = ("全球發售", "全球发售")
IPO_RESULT_KEYS = ("最終發售價及配發結果", "最终发售价及配发结果", "配發結果公告", "配发结果公告")
NOISE_KEYS = ("供股", "董事名單", "董事名单", "收購", "收购", "盈利警告", "復牌", "停牌",
              "合併", "合并", "澄清", "月報表", "翌日披露")


def classify(title):
    if any(k in title for k in NOISE_KEYS):
        return "noise"
    if any(k in title for k in IPO_RESULT_KEYS):
        return "result"
    if any(k in title for k in IPO_OFFER_KEYS):
        return "offer"
    return "other"


def _pdf_text(link):
    os.makedirs(CACHE_DIR, exist_ok=True)
    fn = os.path.join(CACHE_DIR, re.sub(r"[^0-9A-Za-z_.-]", "_", link.split("/")[-1]))
    if not os.path.exists(fn):
        with open(fn, "wb") as f:
            f.write(_get(link, timeout=120))
    import pdfplumber
    parts = []
    with pdfplumber.open(fn) as pdf:
        for p in pdf.pages:
            parts.append(p.extract_text() or "")
    return "\n".join(parts)


def _f(s):
    return float(s.replace(",", ""))


def _i(s):
    return int(s.replace(",", ""))


def _flat(text):
    return re.sub(r"[ \t\u3000]+", " ", text)


def _clean_company(s):
    s = re.sub(r"\s+", "", s or "")
    for p in ("本公告所用界定詞彙與", "本公告所用詞彙與", "本公告所用詞彙應與",
              "本公告所用詞彙", "否則本公告所用詞彙與", "務請細閱由", "決定是否投資於提呈發售的股份前應閱覽",
              "本公司", "及", "與", "由", "為"):
        if s.startswith(p) and len(s) > len(p) + 6:
            return s[len(p):]
    return s


def _match_list(text, names):
    hit = []
    for n in names:
        if n in text and n not in hit:
            hit.append(n)
    return hit


def parse_offer(text):
    d = {}
    flat = _flat(text)

    m = re.search(r"股份代號\s*[：:]\s*(\d{3,5})", flat)
    if m:
        d["code"] = m.group(1).zfill(5)
    for name in re.findall(r"([\u4e00-\u9fa5（）()·]{2,30}?(?:股份有限公司|有限公司))", flat):
        if any(b in name for b in EXCHANGE_BODIES):
            continue
        if any(x in name for x in ("保薦人", "證券", "融資", "會計", "律師", "賬簿", "經辦")):
            continue
        d["company"] = _clean_company(name)
        break

    for key, pat in [
        ("offer_shares", r"全球發售[\u4e00-\u9fa5]{0,8}發售股份數目\s*[：:]\s*([\d,]+)\s*股"),
        ("hk_shares", r"香港發售股份數目\s*[：:]\s*([\d,]+)\s*股"),
        ("intl_shares", r"國際發售股份數目\s*[：:]\s*([\d,]+)\s*股"),
    ]:
        if key in d:
            continue
        mm = re.search(pat, flat)
        if mm:
            d[key] = _i(mm.group(1))

    for pat in [
        r"最高發售價[格]?[^\d]{0,44}?每股(?:H股|發售股份)([\d,]+\.?\d*)\s*港元",
        r"發售價將不會高於每股發售股份([\d,]+\.?\d*)\s*港元",
    ]:
        mm = re.search(pat, flat)
        if mm:
            d["price_cap"] = _f(mm.group(1)); break
    for pat in [
        r"預期(?:不會|不)低於每股(?:發售股份|H股)\s*([\d,]+\.?\d*)\s*港元",
        r"不低於每股(?:發售股份|H股)\s*([\d,]+\.?\d*)\s*港元",
    ]:
        mm = re.search(pat, flat)
        if mm:
            d["price_floor"] = _f(mm.group(1)); break
    mm = re.search(r"發售價範圍\s*([\d,]+\.?\d*)\s*港元\s*[—\-~至]\s*([\d,]+\.?\d*)\s*港元", flat)
    if mm:
        d.setdefault("price_floor", _f(mm.group(1)))
        d.setdefault("price_cap", _f(mm.group(2)))
    for pat in [
        r"最低發售價為每股(?:發售股份|H股)([\d,]+\.?\d*)\s*港元",
        r"發售價將為每股H股([\d,]+\.?\d*)\s*港元",
    ]:
        mm = re.search(pat, flat)
        if mm:
            d["price_min"] = _f(mm.group(1)); break

    mm = re.search(r"每手\s*([\d,]+)\s*股", flat)
    if mm:
        d["lot"] = _i(mm.group(1))

    d["greenshoe"] = bool(re.search(r"超額配股權", flat))
    d["cornerstone"] = bool(re.search(r"基石投資者", flat))
    d["mechanism_b"] = bool(re.search(r"機制B", flat))
    d["adjust_right"] = bool(re.search(r"發售量調整權", flat))
    mm = re.search(r"下調最多\s*([\d.]+)\s*%", flat)
    if mm:
        d["price_cut"] = _f(mm.group(1))

    for pat in (
        r"([\u4e00-\u9fa5A-Za-z（）()·&]{4,44}?(?:有限公司|Limited|LIMITED))[\s\S]{0,10}?(?:獨家|聯席|聯合)?保薦人",
        r"([\u4e00-\u9fa5A-Za-z（）()·]{4,40}?有限公司)\s*(?:擔任|作为)\s*(?:獨家|聯席)?保薦人",
        r"就全球發售而言，([\u4e00-\u9fa5A-Za-z（）()·\s]{3,60}?)擔任獨家保薦人",
    ):
        mm = re.search(pat, flat)
        if mm:
            cand = re.sub(r"\s+", "", mm.group(1))
            if not any(b.replace(" ", "") in cand for b in EXCHANGE_BODIES):
                d["sponsor"] = cand
                break

    mm = re.search(r"([\u4e00-\u9fa5A-Za-z（）()·\s]{3,50}?)作為穩定價格操作人", flat)
    if mm:
        d["stabilizing"] = re.sub(r"[（(].*$", "", re.sub(r"\s+", "", mm.group(1))).strip()

    def dt(label, gap=140):
        mm = re.search(re.escape(label) + r"[\s\.。…·]{0,160}?(\d{4})年(\d{1,2})月(\d{1,2})日", flat)
        return "%04d-%02d-%02d" % tuple(int(g) for g in mm.groups()) if mm else None

    d["start_date"] = dt("香港公開發售開始")
    d["close_date"] = None
    for lab in ("完成電子認購申請的截止時間", "完成電子申請的截止時間",
                "使用網上白表服務完成電子申請的截止時間",
                "遞交白色申請表格的截止時間", "截止辦理香港公開發售申請登記",
                "遞交申請的截止時間", "辦理香港公開發售申請登記"):
        d["close_date"] = dt(lab)
        if d["close_date"]:
            break
    if not d["close_date"]:
        mm = re.search(r"截止時間[\s\.。…·]{0,220}?(\d{4})年(\d{1,2})月(\d{1,2})日", flat)
        if mm:
            d["close_date"] = "%04d-%02d-%02d" % tuple(int(g) for g in mm.groups())
    d["pricing_date"] = dt("預期定價日")
    d["listing_date"] = (dt("預期H股將於") or dt("預期H股於") or dt("預期H股在聯交所開始買賣")
                         or dt("開始在聯交所買賣") or dt("開始買賣"))

    mm = re.search(r"香港公開發售[^\n]{0,120}?佔\s*全球發售項下初步可供認購發售股份[^\n]{0,20}?約\s*([\d.]+)%", flat)
    if mm:
        d["hk_ratio"] = _f(mm.group(1))
    mm = re.search(r"增加至\s*[\d,]+\s*股發售股份，佔\s*全球發售項下初步可供認購發售股份數目約\s*([\d.]+)%", flat)
    if mm:
        d["hk_ratio_max"] = _f(mm.group(1))

    # 扩展字段：明星基石 / 赛道 / 旧股
    d["star_cornerstones"] = _match_list(flat, STAR_CORNERSTONES)
    sec = None
    for label, kws in HOT_SECTORS:
        if any(k in flat for k in kws):
            sec = label; break
    if sec is None:
        for label, kws in COLD_SECTORS:
            if any(k in flat for k in kws):
                sec = label; break
    d["sector"] = sec
    d["has_oldshares"] = bool(re.search(r"銷售股份", flat)) and not re.search(r"並無銷售股份", flat)
    d["lockup6m"] = bool(re.search(r"六(?:個)?月|6個月", flat))
    return d


def parse_result(text):
    d = {}
    flat = _flat(text)

    mm = re.search(r"最終發售價\s*[：:]\s*每股H股([\d,]+\.?\d*)\s*港元", flat)
    if mm:
        d["final_price"] = _f(mm.group(1))
    mm = re.search(r"股份代號\s*[：:]\s*(\d{3,5})", flat)
    if mm:
        d["code"] = mm.group(1).zfill(5)

    ms = re.findall(r"認購水平\s*([\d,]+\.?\d*)\s*倍", flat)
    if len(ms) >= 1:
        d["hk_oversub"] = _f(ms[0])
    if len(ms) >= 2:
        d["intl_oversub"] = _f(ms[1])

    mm = re.search(r"有效申請數目\s*([\d,]+)", flat)
    if mm:
        d["valid_apps"] = _i(mm.group(1))
    mm = re.search(r"成功申請數目\s*([\d,]+)", flat)
    if mm:
        d["success_apps"] = _i(mm.group(1))

    for key, pat in [
        ("offer_shares", r"全球發售[\u4e00-\u9fa5]{0,8}發售股份數目\s*[：:]\s*([\d,]+)"),
        ("hk_shares", r"香港發售股份數目\s*[：:]\s*([\d,]+)"),
        ("intl_shares", r"國際發售股份數目\s*[：:]\s*([\d,]+)"),
    ]:
        mm = re.search(pat, flat)
        if mm:
            d[key] = _i(mm.group(1))

    for pat in (
        r"上市時已發行股份數目\s*[：:]?\s*([\d,]{6,})",
        r"上市後已發行股份數目[^\d]{0,40}?([\d,]{6,})",
        r"已發行股份數目（於任何超額配股權行使之前）[^\d]{0,20}?([\d,]{6,})",
    ):
        mm = re.search(pat, flat)
        if mm:
            d["total_shares"] = _i(mm.group(1)); break
    mm = re.search(r"預期市值\s*([\d,]+\.?\d*)\s*百萬港元", flat)
    if mm:
        d["mktcap_m"] = _f(mm.group(1))
    mm = re.search(r"發售價範圍\s*([\d,]+\.?\d*)\s*港元\s*[—\-~至]\s*([\d,]+\.?\d*)\s*港元", flat)
    if mm:
        d["range_floor"] = _f(mm.group(1)); d["range_cap"] = _f(mm.group(2))
    mm = re.search(r"(?:上市時的市值將約為|市值將約為|市值約為)\s*([\d,]+\.?\d*)\s*億港元", flat)
    if mm:
        d["mktcap_yi"] = _f(mm.group(1))
    mm = re.search(r"發售價\s*[：:]?\s*每股H股([\d,]+\.?\d*)\s*港元", flat)
    if mm and "final_price" not in d:
        d["final_price"] = _f(mm.group(1))
    return d


# ---------------------------------------------------------------- 评分

# 港股通纳入的硬性前提是「恒生综合指数成份股」，其小型股准入线按恒生指数公司公布的
# 平均月度成交额对应市值动态调整（非固定 100 亿）。取近期检讨口径约 93.03 亿港元，
# 可用 CONNECT_THRESHOLD_OVERRIDE 按代码覆盖经报道核实的精确门槛。
CONNECT_THRESHOLD = 93.03e8
CONNECT_THRESHOLD_OVERRIDE = {}  # 例：{"00977": 93.03e8}

DIMS = [
    ("issuer",      "发行人与保荐人", 0.15),
    ("cornerstone", "基石与锁仓结构", 0.15),
    ("heat",        "市场热度与情绪", 0.15),
    ("institution", "机构认可度",     0.10),
    ("valuation",   "估值与定价",     0.15),
    ("structure",   "筹码与发售结构", 0.10),
    ("funding",     "资金与档期冲突", 0.10),
    ("connect",     "入通预期",       0.10),
]


def _clamp(v, lo=20, hi=100):
    return max(lo, min(hi, round(v)))


_SP_STRIP_RE = re.compile(r"[\s\u3000\.·．・（）()【】\[\]，,、。;；:：/\\\-—_]+")


def _sp_norm(s):
    """保荐人名称归一化：去掉空白/标点/括号，统一大小写，便于繁简子串匹配（与 JS 侧 spNorm 一致）。"""
    return _SP_STRIP_RE.sub("", str(s or "")).lower()


FIRST_TIER_N = [_sp_norm(k) for k in FIRST_TIER_SPONSORS]
SECOND_TIER_N = [_sp_norm(k) for k in SECOND_TIER_SPONSORS]


def sponsor_tier(s):
    sn = _sp_norm(s)
    if any(k in sn for k in FIRST_TIER_N):
        return "一线"
    if any(k in sn for k in SECOND_TIER_N):
        return "二线"
    return "中小"


MANUAL_FACTS = {
    "02437": {
        "sponsor": "中國國際金融香港證券有限公司（中金，獨家）",
        "cs": ["青州國有投資集團", "ACCF Capital", "泰康人壽"],
        "cs_ratio_pct": 35.77,
        "stars": ["泰康人壽"],
        "greenshoe": True,
        "stabilizing": "中國國際金融香港證券有限公司",
        "mechanism_b": True,
        "hk_ratio_max": None,
        "intl_oversub": None,
    },
    "07682": {
        "sponsor": "華富建業企業融資有限公司（獨家）",
        "cs": ["New Heritage Healthcare（陶氏家族）", "Activation Fund（胡野碧）"],
        "cs_ratio_pct": 36.57,
        "stars": [],
        "greenshoe": True,
        "stabilizing": "華富建業證券有限公司",
        "mechanism_b": True,
        "lot": 1000,
        "price_floor": 1.29,
        "hk_ratio_max": None,
        "intl_oversub": None,
        "listing_date": "2026-12-16",
        "sector": "医疗保健 · 中成药",
    },
    "06800": {
        "sponsor": "招商證券（香港）有限公司、國泰君安融資有限公司（聯席）",
        "cs": ["SinoFortune Fund SPC", "前海國際基金管理", "CDH Global Frontier（鼎暉）", "高騰國際資產管理"],
        "cs_ratio_pct": 36.9,
        "stars": [],
        "greenshoe": False,
        "stabilizing": None,
        "mechanism_b": True,
        "lot": 50,
        "price_floor": 216,
        "hk_ratio_max": None,
        "intl_oversub": None,
    },
    "00977": {
        "sponsor": "華泰金融控股（香港）有限公司（獨家）",
        "cs": [],
        "cs_ratio_pct": None,
        "stars": [],
        "greenshoe": False,
        "stabilizing": None,
        "mechanism_b": True,
        "hk_ratio_max": 15,
        "intl_oversub": 2.08,
    },
    "09941": {
        "sponsor": "廣發證券、中國國際金融香港證券有限公司、中信證券（聯席）",
        "cs": [],
        "cs_ratio_pct": None,
        "stars": [],
        "greenshoe": True,
        "stabilizing": "中國國際金融香港證券有限公司",
        "mechanism_b": True,
        "lot": 50,
        "hk_ratio_max": None,
        "intl_oversub": 3.01,
    },
    "02384": {
        "sponsor": "UBS AG Hong Kong Branch、海通國際證券、廣發證券、中信證券（聯席）",
        "cs": ["禮來", "比亞迪", "梅賽德斯-奔馳", "諾和諾德", "Bosch"],
        "cs_ratio_pct": 50,
        "stars": ["禮來", "比亞迪", "奔馳", "諾和諾德"],
        "greenshoe": True,
        "stabilizing": "UBS AG Hong Kong Branch",
        "mechanism_b": True,
        "lot": 100,
        "hk_ratio_max": None,
        "intl_oversub": 3.17,
    },
    "03275": {
        "sponsor": "華英證券（香港）有限公司（獨家）",
        "cs": ["先聲藥業", "蘇州市資產管理"],
        "cs_ratio_pct": 4.6,
        "stars": [],
        "greenshoe": True,
        "stabilizing": "華英證券（香港）有限公司",
        "mechanism_b": True,
        "hk_ratio_max": None,
        "intl_oversub": 1.32,
    },
    "02206": {
        "sponsor": "廣發證券、農銀國際（聯席）",
        "cs": [],
        "cs_ratio_pct": None,
        "stars": [],
        "greenshoe": False,
        "stabilizing": None,
        "mechanism_b": True,
        "hk_ratio_max": None,
        "intl_oversub": 1.25,
    },
    "03707": {
        "sponsor": "國泰君安融資有限公司（獨家）",
        "cs": [],
        "cs_ratio_pct": None,
        "stars": [],
        "greenshoe": False,
        "stabilizing": None,
        "mechanism_b": True,
        "hk_ratio_max": None,
        "intl_oversub": 1.41,
    },
    "06935": {
        "sponsor": "中信證券（香港）（獨家）",
        "cs": [],
        "cs_ratio_pct": None,
        "stars": [],
        "greenshoe": False,
        "stabilizing": None,
        "mechanism_b": True,
        "hk_ratio_max": None,
        "intl_oversub": 1.79,
    },
    "09621": {
        "sponsor": "中信建投（國際）融資有限公司（獨家）",
        "cs": ["CDH Global（鼎暉投資）"],
        "cs_ratio_pct": 5.6,
        "stars": [],
        "greenshoe": False,
        "stabilizing": None,
        "mechanism_b": True,
        "hk_ratio_max": None,
        "intl_oversub": 1.3,
    },
    "02681": {
        "sponsor": "中信建投國際（獨家）",
        "cs": ["Flourish Holding", "Pine Vigor Capital", "傳音國際", "江波龍", "Gottfried", "雄獅有限公司", "陳俊成"],
        "cs_ratio_pct": 42.5,
        "stars": [],
        "greenshoe": True,
        "stabilizing": "中信建投國際",
        "mechanism_b": True,
        "price_floor": 72.29,
        "hk_ratio_max": None,
        "intl_oversub": 1.45,
    },
    "03364": {
        "sponsor": "華泰國際、廣發證券（聯席）",
        "cs": ["啟承資本", "順德國資"],
        "cs_ratio_pct": 16.7,
        "stars": [],
        "greenshoe": False,
        "stabilizing": None,
        "mechanism_b": True,
        "hk_ratio_max": None,
        "intl_oversub": 1.48,
    },
    "02065": {
        "sponsor": "國泰君安國際（獨家）",
        "cs": [],
        "cs_ratio_pct": None,
        "stars": [],
        "greenshoe": False,
        "stabilizing": "國泰君安國際",
        "mechanism_b": False,
        "hk_ratio": 5,
        "hk_ratio_max": None,
        "intl_oversub": 1.05,
    },
    "07672": {
        "sponsor": "中信建投國際（獨家）",
        "cs": [],
        "cs_ratio_pct": None,
        "stars": [],
        "greenshoe": False,
        "stabilizing": "中信建投國際",
        "mechanism_b": True,
        "hk_ratio_max": None,
        "intl_oversub": 1.13,
    },
    "09917": {
        "sponsor": "華泰國際、中信證券、中信里昂（聯席）",
        "cs": ["歌爾微電子", "瑞聲科技", "舜宇光學", "國調基金", "招商銀行"],
        "cs_ratio_pct": 45.68,
        "stars": ["國調基金", "招商銀行"],
        "greenshoe": True,
        "stabilizing": None,
        "mechanism_b": False,
        "price_floor": 231,
        "hk_ratio": 5,
        "hk_ratio_max": None,
        "intl_oversub": None,
    },
    "00054": {
        "sponsor": "廣發證券（獨家）",
        "cs": ["廣發基金", "匯添富基金", "富國基金", "易方達基金"],
        "cs_ratio_pct": 26.3,
        "stars": ["易方達基金"],
        "greenshoe": True,
        "stabilizing": None,
        "mechanism_b": True,
        "hk_ratio_max": None,
        "intl_oversub": None,
    },
    "03671": {  # 優艾智合機器人：一口价 16.20；中金独家保荐；公开占 5%
        "sponsor": "中國國際金融香港證券有限公司（獨家）",
        "cs": ["建精東投（合肥國資）"],
        "cs_ratio_pct": 19.61,
        "stars": [],
        "greenshoe": True,
        "stabilizing": "中國國際金融香港證券有限公司",
        "mechanism_b": False,
        "hk_ratio_max": None,
        "intl_oversub": None,
        "lot": 200,
        "price_floor": 16.20,
        "price_cap": 16.20,
        "start_date": "2026-12-21",
        "close_date": "2026-12-24",
        "listing_date": "2026-12-30",
        "sector": "工業機器人 · 具身智能",
    },
    "03917": {  # 昆侖新材：一口价 9.03（机制B）；中信建投国际 + 平安证券（香港）联席保荐
        "sponsor": "中信建投（國際）融資有限公司、平安證券（香港）資本有限公司（聯席）",
        "cs": [],
        "cs_ratio_pct": None,
        "stars": [],
        "greenshoe": False,
        "stabilizing": None,
        "mechanism_b": True,
        "hk_ratio_max": None,
        "intl_oversub": None,
        "lot": 500,
        "price_floor": 9.03,
        "price_cap": 9.03,
        "offer_shares": 44684000,
        "start_date": "2026-12-18",
        "close_date": "2026-12-23",
        "listing_date": "2026-12-29",
        "sector": "新能源·储能",
    },
    "06155": {  # 曦華科技：一口价 38.88；农银国际独家保荐；无基石
        "sponsor": "農銀國際融資有限公司（獨家）",
        "cs": [],
        "cs_ratio_pct": None,
        "stars": [],
        "greenshoe": False,
        "stabilizing": None,
        "mechanism_b": False,
        "hk_ratio_max": None,
        "intl_oversub": None,
        "lot": 100,
        "price_floor": 38.88,
        "price_cap": 38.88,
        "offer_shares": 11602500,
        "hk_shares": 580200,
        "start_date": "2026-12-21",
        "close_date": "2026-12-24",
        "listing_date": "2026-12-30",
        "sector": "半導體 · 端側 AI 芯片",
    },
    "03257": {  # 精實測控：区间 26.31–36.83（机制B）；中金 + 浦银国际联席保荐
        "sponsor": "中國國際金融香港證券有限公司、浦銀國際融資有限公司（聯席）",
        "cs": ["香港道氏技術（A股 300409 全資子公司）"],
        "cs_ratio_pct": 16.67,
        "stars": [],
        "greenshoe": True,
        "stabilizing": "中國國際金融香港證券有限公司",
        "mechanism_b": True,
        "hk_ratio_max": None,
        "intl_oversub": None,
        "lot": 100,
        "price_floor": 26.31,
        "price_cap": 36.83,
        "offer_shares": 11403500,
        "start_date": "2026-12-21",
        "close_date": "2026-12-24",
        "listing_date": "2026-12-30",
        "sector": "智能測控裝備",
    },
}

def apply_manual_facts(rec):
    """封面保荐人/基石专章/绿鞋/机制/国际配售倍数等 PDF 正文正则提取不到、
    但已据招股书·配发结果公告及公开报道核实的事实，评分前强制回填（与前端 runner 同源）。"""
    code = str(rec.get("code") or "").zfill(5)
    f = MANUAL_FACTS.get(code)
    if not f:
        return
    o = rec.setdefault("offer", {})
    if f["sponsor"]:
        o["sponsor"] = f["sponsor"]; rec["sponsor_src"] = "anchor"
    cs = f["cs"] or []
    if cs:
        o["cornerstone"] = True; o["cornerstone_names"] = list(cs)
        if f["cs_ratio_pct"] is not None: o["cs_ratio_pct"] = f["cs_ratio_pct"]
        o["star_cornerstones"] = list(f["stars"] or [])
    else:
        o["cornerstone"] = False; o["cornerstone_names"] = []; o["star_cornerstones"] = []
    if f["greenshoe"] is not None: o["greenshoe"] = f["greenshoe"]
    if f.get("stabilizing") is not None: o["stabilizing"] = f["stabilizing"]
    if f["mechanism_b"] is not None: o["mechanism_b"] = f["mechanism_b"]
    if f["hk_ratio_max"] is not None: o["hk_ratio_max"] = f["hk_ratio_max"]
    if f.get("listing_date"): o["listing_date"] = f["listing_date"]
    if f.get("sector"): o["sector"] = f["sector"]
    if f["intl_oversub"] is not None:
        rec.setdefault("result", {})["intl_oversub"] = f["intl_oversub"]
    # 写回展示字段（与前端 runner 同源）：招股书封面/专章表格正则常抓不到，缺失会让页面显示退化并少计筹码分
    if f.get("lot") is not None:
        o["lot"] = f["lot"]
    if f.get("price_floor") is not None:
        o["price_floor"] = f["price_floor"]
    elif not o.get("price_floor") and (rec.get("result") or {}).get("range_floor") is not None:
        o["price_floor"] = rec["result"]["range_floor"]
    if f.get("price_cap") is not None:
        o["price_cap"] = f["price_cap"]
    elif not o.get("price_cap") and (rec.get("result") or {}).get("range_cap") is not None:
        o["price_cap"] = rec["result"]["range_cap"]
    if f.get("offer_shares") is not None:
        o["offer_shares"] = f["offer_shares"]
    if f.get("hk_shares") is not None:
        o["hk_shares"] = f["hk_shares"]
    if f.get("start_date"):
        o["start_date"] = f["start_date"]
    if f.get("close_date"):
        o["close_date"] = f["close_date"]
    if f.get("hk_ratio") is not None:
        o["hk_ratio"] = f["hk_ratio"]
    elif o.get("hk_ratio") is None and o.get("hk_shares") and o.get("offer_shares"):
        o["hk_ratio"] = round(o["hk_shares"] / o["offer_shares"] * 100, 1)


def score_stock(rec, concurrent_count):
    """基于港交所公告（+ 智通财经孖展数据）可自动获取的字段，计算八维评分与依据。"""
    o = dict(rec.get("offer", {}))
    r = rec.get("result", {})
    if not o.get("price_floor") and r.get("range_floor"):
        o["price_floor"] = r["range_floor"]
    if not o.get("price_cap") and r.get("range_cap"):
        o["price_cap"] = r["range_cap"]
    basis = {}

    name = rec.get("name", "") + (o.get("company") or "")
    cap = o.get("price_cap")
    shares = o.get("offer_shares") or r.get("offer_shares")
    # 募资额必须以最终定价为准；尚未定价时才退而用招股价上限估算，并标注口径
    fp0 = r.get("final_price")
    unit_price = fp0 if fp0 else cap
    funds_estimated = fp0 is None
    funds = (unit_price * shares) if (unit_price and shares) else None
    is_b = bool(re.search(r"－Ｂ|-B$|Ｂ$", name))
    is_p = bool(re.search(r"－Ｐ|-P$", rec.get("name", "")))
    sp = o.get("sponsor", "")
    tier = sponsor_tier(sp)
    margin = rec.get("margin") or {}
    m_times = margin.get("times")

    # 1 发行人与保荐人
    s1 = 50
    p1 = []
    if tier == "一线":
        s1 += 18; p1.append("一线保荐人 %s" % sp)
    elif tier == "二线":
        s1 += 8; p1.append("二线保荐人 %s" % sp)
    elif sp:
        p1.append("保荐人 %s（中小投行，定价与护盘能力待观察）" % sp)
    else:
        p1.append("保荐人未从公告正文识别（多为封面 logo，需人工核对）")
    if funds is not None:
        yi = funds / 1e8
        if yi >= 20: s1 += 16
        elif yi >= 10: s1 += 10
        elif yi >= 5: s1 += 6
        elif yi >= 2: s1 += 2
        p1.append("%s约 %.1f 亿港元" % ("募资规模（按上限价估算）" if funds_estimated else "募资规模", yi))
    else:
        p1.append("募资规模数据缺失")
    if is_b:
        s1 -= 6; p1.append("未盈利生物科技（-B），基本面不确定性偏高")
    if is_p:
        s1 -= 3; p1.append("特专科技（-P），适用 18C 章节")
    s1 = _clamp(s1, 30, 94)
    basis["issuer"] = "；".join(p1)

    # 2 基石与锁仓结构
    s2 = 48
    p2 = []
    stars = o.get("star_cornerstones") or []
    has_cs = bool(o.get("cornerstone"))
    cs_ratio = o.get("cs_ratio_pct")  # 基石认购占「发售股份」比例（%），来自基石章节/配发公告
    if has_cs:
        # 先按基石占发售比例分档（锁仓厚度），再叠加明星基石
        if cs_ratio is not None:
            if cs_ratio >= 40:
                s2 += 18
                p2.append("厚基石：占发售股份约 %.0f%%，长线锁仓充分" % cs_ratio)
            elif cs_ratio >= 25:
                s2 += 14
                p2.append("基石占发售股份约 %.0f%%，锁仓较充分" % cs_ratio)
            elif cs_ratio >= 10:
                s2 += 9
                p2.append("基石占发售股份约 %.0f%%，有一定托底" % cs_ratio)
            else:
                s2 += 4
                p2.append("薄基石：仅占发售股份约 %.0f%%，托底有限" % (cs_ratio or 0))
        else:
            s2 += 6; p2.append("已引入基石投资者")
        if len(stars) >= 3:
            s2 += 14; p2.append("含 %d 家明星基石（%s）" % (len(stars), "、".join(stars[:4])))
        elif stars:
            s2 += 9; p2.append("含明星基石（%s）" % "、".join(stars[:3]))
        elif cs_ratio is None:
            s2 += 2; p2.append("基石名单未识别出知名机构")
    else:
        s2 -= 10; p2.append("未引入基石投资者，缺少长线锁仓资金托底")
    if o.get("has_oldshares"):
        s2 -= 8; p2.append("含销售股份（老股套现），上市后抛压风险偏高")
    if o.get("lockup6m") and has_cs:
        s2 += 4; p2.append("基石设有约 6 个月锁定期")
    s2 = _clamp(s2, 25, 96)
    basis["cornerstone"] = "；".join(p2)

    # 3 市场热度与情绪
    s3 = None
    p3 = []
    final_oversub = r.get("hk_oversub")   # 已公布配发结果后的公开发售最终超购
    if final_oversub:
        # 已上市/已定价并公布配发：以最终公开发售超购定档（权威），孖展仅留档参考
        x = final_oversub
        s3 = 98 if x > 1000 else 92 if x > 300 else 85 if x > 100 else 77 if x > 50 else 67 if x > 15 else 56 if x > 5 else 40
        if r.get("oversub_preliminary"):
            p3.append("公开发售超购约 %.0f 倍（市场初步口径，配发结果公告待出）" % x)
        else:
            p3.append("公开发售最终超购 %.1f 倍（已公布配发结果）" % x)
        if r.get("valid_apps"):
            p3.append("有效申请约 %s 份" % format(r["valid_apps"], ","))
    if m_times is not None and not final_oversub:
        if m_times > 1000: s3 = 98
        elif m_times > 300: s3 = 92
        elif m_times > 100: s3 = 85
        elif m_times > 50: s3 = 77
        elif m_times > 15: s3 = 67
        elif m_times > 5: s3 = 56
        elif m_times >= 1: s3 = 46
        else: s3 = 36
        p3.append("实时孖展超购约 %.0f 倍（%s %s）" % (
            m_times, margin.get("source") or "智通财经《新股孖展统计》",
            (margin.get("date") or "")[:16]))
        _br = margin.get("brokers") or {}
        if _br:
            _top = sorted(_br.items(), key=lambda x: -x[1])[:4]
            p3.append("借出主力：" + "、".join("%s %.2f 億" % (k, v) for k, v in _top))
            if margin.get("other_yi"):
                p3.append("其余券商合计 %.2f 億" % margin["other_yi"])
    if s3 is None:
        hr = o.get("hk_ratio")
        if hr is None:
            s3 = 60; p3.append("招股进行中，暂无认购数据，按中性处理")
        elif hr <= 10:
            s3 = 70; p3.append("香港公开发售初始占比仅 %.1f%%，货量小易触发抢筹" % hr)
        elif hr <= 15:
            s3 = 62; p3.append("香港公开发售占比 %.1f%%" % hr)
        else:
            s3 = 54; p3.append("香港公开发售占比达 %.1f%%，初始货量偏多" % hr)
    s3 = _clamp(s3, 30, 100)
    basis["heat"] = "；".join(p3)

    # 4 机构认可度
    s4 = 50
    p4 = []
    if r.get("intl_oversub") is not None:
        io = r["intl_oversub"]
        if io >= 10: s4 += 26
        elif io >= 5: s4 += 17
        elif io >= 2: s4 += 8
        else: s4 -= 8
        p4.append("国际配售认购 %.1f 倍" % io)
    else:
        if r.get("final_price") is not None:
            p4.append("国际配售认购倍数未披露（配发结果未单列）")
        else:
            p4.append("国际配售倍数招股阶段不公布，待上市前配发结果披露")
    if o.get("greenshoe"):
        s4 += 10; p4.append("设超额配股权（绿鞋）")
    else:
        s4 -= 6; p4.append("无绿鞋，缺少上市后护盘机制")
    if o.get("stabilizing"):
        s4 += 6; p4.append("稳定价格操作人 %s" % o["stabilizing"])
    s4 = _clamp(s4, 25, 96)
    basis["institution"] = "；".join(p4)

    # 5 估值与定价
    s5 = 62
    p5 = []
    fp = r.get("final_price")
    if cap and o.get("price_floor"):
        w = (cap - o["price_floor"]) / o["price_floor"]
        if w <= 0.03: s5 = 80; p5.append("招股价区间仅 %.1f%%，定价信心较足" % (w * 100))
        elif w <= 0.08: s5 = 73; p5.append("招股价区间 %.1f%%，较窄" % (w * 100))
        elif w <= 0.15: s5 = 65; p5.append("招股价区间 %.1f%%" % (w * 100))
        else: s5 = 56; p5.append("招股价区间宽达 %.1f%%，定价不确定" % (w * 100))
    elif cap:
        p5.append("仅披露最高发售价 %.2f 港元" % cap)
    if fp and o.get("price_floor") and cap:
        fl = o["price_floor"]
        if fp <= fl + 1e-9:
            s5 += 8; p5.append("最终下限定价 %.2f 港元，为二级留出安全垫" % fp)
        elif fp >= cap - 1e-9:
            s5 -= 6; p5.append("最终上限定价 %.2f 港元，二级空间被压缩" % fp)
        else:
            pos = (fp - fl) / (cap - fl)  # 0=下限，1=上限
            if pos <= 0.32:
                s5 += 5; p5.append("最终定价 %.2f 港元，落在区间偏下（约 %.0f%% 分位），留有一定安全垫" % (fp, pos * 100))
            elif pos >= 0.68:
                s5 -= 3; p5.append("最终定价 %.2f 港元，落在区间偏上（约 %.0f%% 分位）" % (fp, pos * 100))
            else:
                p5.append("最终定价 %.2f 港元，落在区间中段（约 %.0f%% 分位）" % (fp, pos * 100))
    if o.get("price_min") and o.get("price_floor") and o["price_min"] < o["price_floor"]:
        s5 -= 8; p5.append("留有发售价下调后门，下限可至 %.2f 港元" % o["price_min"])
    # 入场费：已定价按最终定价，否则按上限价（招股期间券商按上限冻结资金）
    entry_px = fp if fp else cap
    if entry_px and o.get("lot"):
        entry = o["lot"] * entry_px * 1.01008
        p5.append("一手入场费约 %s 港元%s" % (
            format(int(round(entry)), ","), "" if fp else "（按上限价冻结）"))
        if entry <= 3000: s5 += 6
        elif entry <= 8000: s5 += 2
        elif entry > 20000: s5 -= 6
    s5 = _clamp(s5, 32, 94)
    basis["valuation"] = "；".join(p5) if p5 else "定价信息有限"

    # 6 筹码与发售结构
    s6 = 58
    p6 = []
    hr = o.get("hk_ratio")
    if hr is not None:
        if hr <= 10:
            s6 += 8; p6.append("公开发售初始占比仅 %.1f%%（机制尚未回拨时），货量小" % hr)
        elif hr >= 15:
            s6 -= 6; p6.append("公开发售初始占比 %.1f%%，散户货量偏多" % hr)
        else:
            p6.append("公开发售初始占比 %.1f%%" % hr)
    if o.get("mechanism_b"):
        s6 += 6; p6.append("机制B：公开发售比例固定、不回拨，机构锁筹")
    elif o.get("hk_ratio_max"):
        s6 -= 3; p6.append("机制A：最高可回拨至 %.0f%%，热度过高时散户货量放大" % o["hk_ratio_max"])
    if o.get("greenshoe"):
        s6 += 6; p6.append("有绿鞋")
    if o.get("has_oldshares"):
        s6 -= 6; p6.append("含老股销售")
    if o.get("sector") in [x[0] for x in COLD_SECTORS]:
        s6 -= 4; p6.append("所属赛道偏冷（%s）" % o["sector"])
    elif o.get("sector"):
        p6.append("所属赛道：%s" % o["sector"])
    s6 = _clamp(s6, 30, 92)
    basis["structure"] = "；".join(p6) if p6 else "发售结构信息有限"

    # 7 资金与档期冲突
    n = concurrent_count
    if n <= 1: s7 = 92
    elif n == 2: s7 = 80
    elif n == 3: s7 = 68
    elif n == 4: s7 = 58
    else: s7 = 46
    basis["funding"] = "同期在招新股约 %d 只，孖展额度与资金%s" % (
        n, "集中，冲突小" if n <= 2 else ("略有摊薄" if n <= 4 else "被明显摊薄"))

    # 8 入通预期
    est_mc = None
    if r.get("mktcap_yi"):
        est_mc = r["mktcap_yi"] * 1e8
    elif r.get("mktcap_m"):
        est_mc = r["mktcap_m"] * 1e6
    elif r.get("total_shares") and (r.get("final_price") or cap):
        est_mc = r["total_shares"] * (r.get("final_price") or cap)
    TH = CONNECT_THRESHOLD_OVERRIDE.get(str(rec.get("code") or "").zfill(5), CONNECT_THRESHOLD)
    if est_mc:
        up = max(TH / est_mc - 1, 0)
        if up <= 0:
            s8 = 84; e8 = "估算上市市值约 %.1f 亿港元，已越过港股通市值门槛（约 %.0f 亿）" % (est_mc / 1e8, TH / 1e8)
        elif up <= 0.4:
            s8 = 70; e8 = "估算上市市值约 %.1f 亿港元；港股通门槛约 %.0f 亿，需较发行价再涨约 %.0f%% 方接近线" % (est_mc / 1e8, TH / 1e8, up * 100)
        elif up <= 1.5:
            s8 = 56; e8 = "估算上市市值约 %.1f 亿港元；港股通门槛约 %.0f 亿，需较发行价上涨约 %.0f%% 才有机会" % (est_mc / 1e8, TH / 1e8, up * 100)
        elif up <= 4:
            s8 = 44; e8 = "估算上市市值约 %.1f 亿港元，距港股通门槛（约 %.0f 亿）需上涨约 %.0f%%，短期入通难度大" % (est_mc / 1e8, TH / 1e8, up * 100)
        else:
            s8 = 34; e8 = "估算上市市值仅约 %.1f 亿港元，不足港股通门槛（约 %.0f 亿）的三分之一，入通希望渺茫" % (est_mc / 1e8, TH / 1e8)
    elif funds is None:
        s8, e8 = 50, "规模数据缺失，入通预期按中性处理"
    else:
        yi = funds / 1e8
        if yi >= 30: s8 = 74
        elif yi >= 15: s8 = 64
        elif yi >= 5: s8 = 54
        elif yi >= 2: s8 = 45
        else: s8 = 36
        e8 = "发行规模约 %.1f 亿港元，尚缺上市市值；港股通门槛约 %.0f 亿港元，按规模看 %s" % (
            yi, TH / 1e8, "较有希望" if yi >= 15 else ("仍有距离" if yi >= 5 else "差距明显"))
    s8 = _clamp(s8, 30, 90)
    basis["connect"] = e8

    scores = {"issuer": s1, "cornerstone": s2, "heat": s3, "institution": s4,
              "valuation": s5, "structure": s6, "funding": s7, "connect": s8}
    # 用「整数权重加权和 / 100」求 total：维度分与权重×100 均为整数，避免浮点逐项连加
    # 在 CPython 与 V8 上的最低位分歧，与浏览器端 JS 引擎保持完全一致的 half-to-even 舍入口径。
    _wint = {k: int(round(w * 100)) for k, _, w in DIMS}
    _int_sum = sum(scores[k] * _wint[k] for k, _, w in DIMS)
    total = round(_int_sum / 100, 1)
    return scores, basis, total


def crowd_of(rec, total):
    """拥挤度调整：把「打新价值（成色分）」与「此刻下场的资金效率（入场分）」分开。
    热度高既是认可信号，也意味着中签率被压低、单位资金效率变差，故在成色分之外单独扣减。"""
    o = rec.get("offer", {}) or {}
    r = rec.get("result", {}) or {}
    margin = rec.get("margin") or {}
    pen = 0
    tags = []
    # 1) 认购拥挤：倍数越高，一手中签率越低、单位资金效率越差
    hx = None
    if r.get("hk_oversub"):
        hx = r["hk_oversub"]
    elif margin.get("times") is not None:
        hx = margin["times"]
    if hx is not None:
        if hx > 2000:
            pen += 14; tags.append("超购 >2000×，一手中签率极低")
        elif hx > 1000:
            pen += 11; tags.append("超购 >1000×，中签率很低")
        elif hx > 500:
            pen += 8; tags.append("超购 >500×，申购拥挤")
        elif hx > 200:
            pen += 5; tags.append("超购 >200×，偏向拥挤")
        elif hx > 100:
            pen += 3; tags.append("超购 >100×，开始拥挤")
    # 2) 一手入场费偏高，占用资金（已定价按最终定价）
    cap = r.get("final_price") or o.get("price_cap")
    if cap and o.get("lot"):
        fee = o["lot"] * cap * 1.01008
        if fee > 20000:
            pen += 6; tags.append("入场费 >2 万港元，占用资金偏多")
        elif fee > 10000:
            pen += 3; tags.append("入场费 >1 万港元")
    # 3) 同期新股过多，孖展额度与资金被摊薄
    n = rec.get("concurrent") or 0
    if n >= 5:
        pen += 5; tags.append("同期在招 ≥5 只，资金摊薄明显")
    elif n >= 4:
        pen += 3; tags.append("同期在招 ≥4 只")
    # 4) 招股价区间过宽，定价不确定
    if o.get("price_floor") and cap:
        w = (cap - o["price_floor"]) / o["price_floor"]
        if w > 0.20:
            pen += 3; tags.append("招股价区间 >20%，定价不确定")
    pen = min(pen, 30)
    entry = round(max(total - pen, 0.0), 1)
    return entry, pen, tags


def light_of(total, entry, pen):
    """时机灯：综合成色分与拥挤度，给出此刻的申购时机判断。"""
    if pen >= 8:
        return "过热慎打", "当前过于拥挤（中签率低、资金效率差），建议降杠杆、只做小仓或等拥挤度回落。"
    if entry >= 60 and total >= 60:
        return "积极可打", "成色与资金效率俱佳，可按计划申购，注意暗盘与首日止盈。"
    if entry >= 55:
        return "可打", "性价比尚可，建议控制仓位、止损前置。"
    if entry >= 48:
        return "观望", "优势不足或偏拥挤，可小额试水或放弃。"
    return "回避", "成色与拥挤度均不支持，建议把额度留给更优标的。"


def verdict_of(t):
    if t >= 70:
        return "积极申购", "多个维度同时占优，可正常参与；仍建议按计划设置暗盘/首日止盈。"
    if t >= 55:
        return "谨慎申购", "有亮点也有短板，通常由情绪或估值单点驱动；建议小仓位、控制杠杆，止损前置。"
    if t >= 40:
        return "观望", "优势不足、风险偏多，参与性价比一般；可放弃或只做极小额试水。"
    return "建议回避", "结构或基本面存在硬伤，破发容错空间低；建议把额度留给更优标的。"


def _parse_date(s):
    try:
        return datetime.datetime.strptime(s, "%Y-%m-%d").date()
    except Exception:
        return None


def _ann_ts(a):
    try:
        return datetime.datetime.strptime(a["date"], "%d/%m/%Y %H:%M")
    except Exception:
        return datetime.datetime.min


# ---------------------------------------------------------------- 华富《新股情報》「今起招股」稿：招股详情自动补全
# 招股书封面保荐人为图片 logo、PDF 正文正则常抓不到；华富《新股情報》「今起招股」稿
# 以规整文字列出全部招股详情（保荐人、招股价、每手、入场费、基石、上市/定价日期），
# 作为通用自动补全源，使任意新上市标的都能拿到关键字段，不再依赖手工锚点表。
_HF_RES = [
    ("offer_shares", re.compile(r"(?:發售股數|发售股数)[：:]\s*([\d,]+(?:\.\d+)?)\s*[萬万]股")),
    ("hk_shares",    re.compile(r"([\d]+(?:\.\d+)?)\s*[萬万]股\s*\(\s*([\d]+(?:\.\d+)?)\s*%\s*\)\s*(?:為|为)香港發售")),
    ("intl_shares",  re.compile(r"([\d]+(?:\.\d+)?)\s*[萬万]股\s*\(\s*([\d]+(?:\.\d+)?)\s*%\s*\)\s*(?:為|为)國際發售")),
    ("price_all",    re.compile(r"(?:發售價|发售价)[：:]\s*([\d]+(?:\.\d+)?)\s*元\s*(?:至\s*([\d]+(?:\.\d+)?)\s*元)?")),
    ("lot",          re.compile(r"每手(?:股數|股数)[：:]\s*([\d,]+)\s*股")),
    ("entry",        re.compile(r"入場費[：:]\s*([\d,]+(?:\.\d+)?)\s*元")),
    ("offer_range",  re.compile(r"公開發售日期[：:]\s*(\d{4})年(\d{1,2})月(\d{1,2})日\s*至\s*(\d{4})年(\d{1,2})月(\d{1,2})日")),
    ("pricing_raw",  re.compile(r"定價日期[：:]\s*(\d{4})年(\d{1,2})月(\d{1,2})日")),
    ("listing_raw",  re.compile(r"上市日期[：:]\s*(\d{4})年(\d{1,2})月(\d{1,2})日")),
    ("sponsor",      re.compile(r"保薦人[：:]\s*([^；;。]+?)\s*(?:；\s*安排行|。|$)")),
    ("gs",           re.compile(r"另有\s*([\d]+(?:\.\d+)?)\s*%\s*超額配股權")),
    ("funds_raw",    re.compile(r"集資規模[：:]\s*([\d]+(?:\.\d+)?)\s*億\s*元?\s*(?:至\s*([\d]+(?:\.\d+)?)\s*億\s*元)?")),
    ("cs_intro",     re.compile(r"基石投資者[：:]\s*[^，。]*?引入\s*(.+?)\s*為基石投資者")),
    ("cs_amt",       re.compile(r"基石投資者[：:][^。]*?投資金額(?:共約|約|共)?\s*([\d,]+(?:\.\d+)?)\s*(億元|万元|萬元)")),
]


def _hf_parse_offer(text):
    d = {}
    for key, rx in _HF_RES:
        m = rx.search(text)
        if not m:
            continue
        g = m.groups()
        try:
            if key == "offer_shares":
                d["offer_shares"] = int(round(float(g[0].replace(",", "")) * 10000))
            elif key == "hk_shares":
                d["hk_shares"] = int(round(float(g[0]) * 10000))
                d["hk_pct"] = float(g[1])
            elif key == "intl_shares":
                d["intl_shares"] = int(round(float(g[0]) * 10000))
            elif key == "price_all":
                lo = float(g[0]); hi = float(g[1]) if g[1] else lo
                d["price_floor"] = lo; d["price_cap"] = hi
            elif key == "lot":
                d["lot"] = int(g[0].replace(",", ""))
            elif key == "entry":
                d["entry_fee"] = float(g[0].replace(",", ""))
            elif key == "offer_range":
                d["start_date"] = "%04d-%02d-%02d" % (int(g[0]), int(g[1]), int(g[2]))
                d["close_date"] = "%04d-%02d-%02d" % (int(g[3]), int(g[4]), int(g[5]))
            elif key == "pricing_raw":
                d["pricing_date"] = "%04d-%02d-%02d" % (int(g[0]), int(g[1]), int(g[2]))
            elif key == "listing_raw":
                d["listing_date"] = "%04d-%02d-%02d" % (int(g[0]), int(g[1]), int(g[2]))
            elif key == "sponsor":
                d["sponsor"] = re.sub(r"\s+", "", g[0])
            elif key == "gs":
                d["greenshoe"] = True
            elif key == "funds_raw":
                lo = float(g[0]); hi = float(g[1]) if g[1] else lo
                d["funds_mid_yi"] = (lo + hi) / 2.0
            elif key == "cs_intro":
                d["cs_names"] = [re.sub(r"\s+", "", x) for x in re.split(r"[、及]", g[0]) if x.strip()]
            elif key == "cs_amt":
                _u = g[1] or "億元"
                _v = float(g[0].replace(",", ""))
                d["cs_amt_yi"] = _v if _u == "億元" else _v / 10000.0
        except Exception:
            continue
    return d


# 华富《新股情報》「今起招股」稿检索词：单关键词可能因措辞变化/限流而漏，多词依次回退并合并结果
_HF_KWS = ("今起招股", "新股情報", "招股")
_HF_CACHE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "hk_ipo_hf.json")


def _hf_merge(out, items):
    """把华富接口返回的稿子解析后并入 out（同代码取字段更多者），返回本次新增条数。"""
    added = 0
    for a in items or []:
        title = a.get("title") or ""
        if "招股" not in title:
            continue
        body = a.get("body") or ""
        body = re.sub(r"<[^>]+>", " ", body)
        for _e, _r in (("&lt;", "<"), ("&gt;", ">"), ("&nbsp;", " "), ("&amp;", "&")):
            body = body.replace(_e, _r)
        body = re.sub(r"\s+", " ", body)
        codes = re.findall(r"[（(](\d{5})[）)]", title)
        if not codes:
            codes = re.findall(r"[（(](\d{5})[）)]", body)
        if not codes:
            continue
        f = _hf_parse_offer(body)
        if not (f.get("sponsor") or f.get("price_cap")):
            continue
        for c in set(codes):
            prev = out.get(c)
            if prev is None or (len(f) > len(prev)):
                out[c] = f
                added += 1
    return added


def _hf_save_cache(out):
    """把本次抓到的华富招股详情写成快照，供接口临时不可用时兜底。"""
    try:
        json.dump({"generated_at": _bj_now(), "items": out},
                  open(_HF_CACHE_PATH, "w", encoding="utf-8"), ensure_ascii=False)
        print("[hf] 缓存快照已写入 %d 只 -> %s" % (len(out), os.path.basename(_HF_CACHE_PATH)))
    except Exception as e:
        print("[hf] 缓存写入失败：%r" % e)


def _hf_load_cache():
    """接口全部失败时读取最近一次成功快照，避免新股保荐人/价区整片空白。"""
    try:
        c = json.load(open(_HF_CACHE_PATH, encoding="utf-8"))
        it = c.get("items") or {}
        if it:
            print("[hf] 接口不可用，改用本地缓存快照（%s）%d 只" % (c.get("generated_at", "-"), len(it)))
        return it
    except Exception:
        return {}


def fetch_hf_offers(limit=60, retries=3):
    """抓华富财经《新股情報》「今起招股」稿，返回 {代码: 招股详情 dict}（保荐人/招股价/每手/基石等）。
    检索词按 _HF_KWS 依次回退并合并；全部检索词都失败时读本地缓存快照兜底。"""
    out = {}
    reached = False
    for kw in _HF_KWS:
        d = None
        for i in range(retries):
            try:
                body = json.dumps({"keyword": kw, "limit": limit}).encode("utf-8")
                req = urllib.request.Request(QUAM, data=body, headers=QUAM_HDR)
                d = json.loads(urllib.request.urlopen(req, timeout=40).read().decode("utf-8", "ignore"))
                break
            except Exception:
                if i == retries - 1:
                    d = None
                    break
                time.sleep(2.0 * (i + 1))
        if d is None:
            print("[hf] 检索词「%s」抓取失败" % kw)
            continue
        reached = True
        n = _hf_merge(out, d.get("items", []))
        print("[hf] 检索词「%s」命中 %d 只（累计 %d 只）" % (kw, n, len(out)))
        if kw == _HF_KWS[0] and len(out) >= 10:
            break  # 首个检索词已覆盖当期全部招股稿，无需再搜其余词
    if not reached:
        return _hf_load_cache()
    if out:
        _hf_save_cache(out)
    return out


def apply_hf_facts(rec, f):
    """用华富「今起招股」稿补全招股详情（优先级：已核实锚点表 > 华富稿 > PDF 正文正则）。"""
    o = rec.setdefault("offer", {})
    if f.get("sponsor"):
        o["sponsor"] = f["sponsor"]
        rec["sponsor_src"] = "hf"
    if f.get("price_floor") is not None:
        o["price_floor"] = f["price_floor"]
    if f.get("price_cap") is not None:
        o["price_cap"] = f["price_cap"]
    if f.get("lot"):
        o["lot"] = f["lot"]
    if f.get("offer_shares"):
        o["offer_shares"] = f["offer_shares"]
    if f.get("hk_shares"):
        o["hk_shares"] = f["hk_shares"]
    if f.get("intl_shares"):
        o["intl_shares"] = f["intl_shares"]
    if f.get("hk_pct") is not None:
        o["hk_ratio"] = f["hk_pct"]
    if f.get("start_date"):
        o["start_date"] = f["start_date"]
    if f.get("close_date"):
        o["close_date"] = f["close_date"]
    if f.get("pricing_date"):
        o["pricing_date"] = f["pricing_date"]
    if f.get("listing_date"):
        o["listing_date"] = f["listing_date"]
    if f.get("greenshoe"):
        o["greenshoe"] = True
    if f.get("entry_fee"):
        o["entry_fee"] = f["entry_fee"]
    if f.get("cs_names"):
        o["cornerstone"] = True
        o["cornerstone_names"] = list(f["cs_names"])
        if o.get("star_cornerstones") is None:
            o["star_cornerstones"] = []
        amt, mid = f.get("cs_amt_yi"), f.get("funds_mid_yi")
        if amt and mid:
            o["cs_ratio_pct"] = round(amt / mid * 100, 1)


def build(days=45):
    anns = fetch_announcements(days=days)
    grouped = {}
    for a in anns:
        k = classify(a["title"])
        if k not in ("offer", "result"):
            continue
        g = grouped.setdefault(a["code"], {"code": a["code"], "name": a["name"]})
        if k not in g or _ann_ts(a) > _ann_ts(g[k]):
            g[k] = a
            g["name"] = a["name"] or g.get("name", "")

    # 招股公告通常早于配发结果公告，可能落在 days 窗口之外：对缺 offer 的标的延长窗口补抓一次
    _missing_offer = [c for c, g in grouped.items() if "offer" not in g]
    if _missing_offer:
        try:
            _wide = fetch_announcements(days=days + 45, rows=600)
        except Exception as _e:
            _wide = []
            print("[offer] 延长窗口补抓失败：%r" % _e)
        for a in _wide:
            if a["code"] in _missing_offer and classify(a["title"]) == "offer":
                g = grouped[a["code"]]
                if "offer" not in g or _ann_ts(a) > _ann_ts(g["offer"]):
                    g["offer"] = a
                    g["name"] = a["name"] or g.get("name", "")

    def work(item):
        code, g = item
        rec = {"code": code, "name": g.get("name", "")}
        for kind in ("offer", "result"):
            a = g.get(kind)
            if not a:
                continue
            try:
                txt = _pdf_text(a["link"])
                rec[kind] = parse_offer(txt) if kind == "offer" else parse_result(txt)
                rec[kind + "_date"] = a["date"]
                rec[kind + "_link"] = a["link"]
            except Exception as e:
                rec[kind + "_error"] = str(e)
        return rec

    with ThreadPoolExecutor(max_workers=4) as ex:
        recs = list(ex.map(work, grouped.items()))

    # 华富财经《新股情報》「今起招股」稿：招股详情规整（保荐人/招股价/每手/基石/日期），
    # 招股书封面保荐人为 logo、PDF 正则常抓不到，故在此作通用补全（随后锚点表会再覆盖已核实项）
    try:
        _hf_off = fetch_hf_offers()
        print("[hf] 今起招股稿 %d 只" % len(_hf_off))
    except Exception as _e:
        _hf_off = {}
        print("[hf] 今起招股稿抓取失败（不影响其余评分）：%r" % _e)
    for _rec in recs:
        _c = str(_rec.get("code") or "").zfill(5)
        _f = _hf_off.get(_c) or _hf_off.get(_rec.get("code"))
        if _f:
            apply_hf_facts(_rec, _f)

    # 孖展数据：优先华富财经《新股情報》逐家券商明细，回落智通财经合计口径
    margins = {}
    try:
        margins = fetch_margin_hf()
        print("[margin] 华富财经逐家明细 %d 只" % len(margins))
    except Exception as _e:
        print("[margin] 华富抓取失败：%r" % _e)
        margins = {}
    if not margins:
        try:
            margins = fetch_margin()
            print("[margin] 回落智通财经合计 %d 只" % len(margins))
        except Exception:
            margins = {}
    def _mkey(x):
        return re.sub(r"[－\-\s（）()0-9A-Za-z.]", "", x or "")[:3]

    def _nmatch(a, b):
        if not a or not b:
            return False
        if a == b:
            return True
        if len(a) == len(b) and len(a) >= 3:
            return sum(1 for i in range(len(a)) if a[i] != b[i]) <= 1
        return False

    for rec in recs:
        rec["margin"] = None
        if not margins:
            continue
        hit = margins.get(rec.get("code"))
        if not hit:
            nm = _mkey(rec.get("name", ""))
            for k, v in margins.items():
                if _nmatch(nm, _mkey(v.get("name", ""))):
                    hit = v; break
        if hit:
            rec["margin"] = hit

    # 手工锚点（补齐公告解析不到的展示字段）必须在状态/募资/评分之前应用，否则会用到空字段
    for rec in recs:
        apply_manual_facts(rec)

    # 状态判定（五档：招股中 / 已截止 / 已定价 / 已上市 / 待定）
    # 口径必须与前端刷新引擎 statusOf 完全一致：已到上市日（含当天）即「已上市」。
    today = _bj_today()
    for rec in recs:
        o = rec.get("offer", {})
        r = rec.get("result", {})
        code = str(rec.get("code") or "").zfill(5)
        cd = _parse_date(o.get("close_date") or "")
        ld = _parse_date(o.get("listing_date") or "")
        if code in POSTPONED_MANUAL:
            rec["status"] = "延迟上市"
        elif ld and ld <= today:
            rec["status"] = "已上市"
        elif r.get("final_price"):
            rec["status"] = "已定价"
        elif cd and cd >= today:
            rec["status"] = "招股中"
        elif cd:
            rec["status"] = "已截止"
        else:
            rec["status"] = "待定"
        price = r.get("final_price") or o.get("price_cap") or 0
        sh = o.get("offer_shares") or r.get("offer_shares") or 0
        rec["funds_hkd"] = round(price * sh, 0) if (price and sh) else None

    # 同期在招数量：以标的招股截止日为基准，统计当日仍处招股期的新股数量（含标的自身，至少 1）
    # 口径与前端刷新引擎 activeAt 保持一致——不按当前状态筛选，避免已定价标的被漏计
    _today = _bj_today()
    for rec in recs:
        o = rec.get("offer", {})
        ref = _parse_date(o.get("close_date") or "") or _today
        n = 0
        for other in recs:
            oo = other.get("offer", {})
            t0, t1 = _parse_date(oo.get("start_date") or ""), _parse_date(oo.get("close_date") or "")
            if t0 and t1 and t0 <= ref <= t1:
                n += 1
        rec["concurrent"] = max(n, 1)

    for rec in recs:
        scores, basis, total = score_stock(rec, rec["concurrent"])
        rec["scores"] = scores
        rec["basis"] = basis
        rec["total"] = total
        entry, pen, tags = crowd_of(rec, total)
        rec["entry"] = entry
        rec["crowd_pen"] = pen
        rec["crowd_tags"] = tags
        ln, ld = light_of(total, entry, pen)
        rec["light"] = ln
        rec["light_desc"] = ld
        v, adv = verdict_of(total)
        rec["verdict"] = v
        rec["advice"] = adv

    def _rank(x):
        st = x.get("status")
        if st == "招股中":
            return 0
        if st == "已上市":
            return 2
        if st == "延迟上市":
            return 3
        return 1
    recs.sort(key=lambda x: (_rank(x), -x["total"]))

    # ---------------------------------------------------------------- 字段来源诊断
    # 快速定位「某只新股为何保荐人/价区/每手/公配为空」：逐只打印关键字段缺失与保荐人来源，
    # 云端 Actions 日志可直接看到，不必等页面渲染后再猜。
    _FIELD_KEYS = ("sponsor", "price_floor", "price_cap", "lot", "offer_shares", "hk_ratio")
    _gaps = []
    for rec in recs:
        o = rec.get("offer", {})
        lack = [k for k in _FIELD_KEYS if not o.get(k)]
        if lack:
            _gaps.append((str(rec.get("code") or ""), rec.get("name") or "", lack,
                          rec.get("sponsor_src") or "-"))
    print("[diag] 关键字段体检：%d 只中 %d 只存在缺失" % (len(recs), len(_gaps)))
    if _gaps:
        for c, n, lack, src in _gaps:
            print("  - %s %-14s 缺 %-30s（保荐人来源 %s）" % (c, n[:14], ",".join(lack), src))
    else:
        print("  - 保荐人 / 价区 / 每手 / 发售股数 / 公配占比 全部齐全")
    _src_stat = {}
    for rec in recs:
        _k = rec.get("sponsor_src") or "（无）"
        _src_stat[_k] = _src_stat.get(_k, 0) + 1
    print("[diag] 保荐人来源分布：%s" % "、".join("%s %d 只" % (k, v) for k, v in sorted(_src_stat.items())))

    return {
        "generated_at": _bj_now(),
        "source": "香港交易所披露易（HKEXnews）· 公告及通告 > 新上市 ＋ 华富财经《新股情報》逐家券商孖展明细",
        "dims": [{"key": k, "name": n, "weight": w} for k, n, w in DIMS],
        "stocks": recs,
    }

eng = sys.modules[__name__]
HERE = os.path.dirname(os.path.abspath(__file__))

UA = eng.UA
SEARCH = eng.SEARCH
CACHE = "/tmp/hkipo_hist"
PDF_DIR = eng.CACHE_DIR
os.makedirs(CACHE, exist_ok=True)
QUAM = "https://www.quamnet.com/api/v1/search/results/web"
QUAM_HDR = {"User-Agent": UA, "Accept": "application/json",
            "Content-Type": "application/json", "Referer": "https://www.quamnet.com/"}
KLINE = "https://web.ifzq.gtimg.cn/appstock/app/kline/kline?param=hk%s,day,,,700"
# 少数新股最终发售价未能在公告/行情管道解析到，按权威源（AASTOCKS / 交易所公告 / 媒体报道）人工核定
ISSUE_PRICE_FIX = {"02788": 10.99, "08549": 0.50, "02583": 29.6, "02627": 12.90}


def _cache(name, default=None):
    p = os.path.join(CACHE, name)
    if os.path.exists(p):
        try:
            return json.load(open(p, encoding="utf-8"))
        except Exception:
            return default if default is not None else {}
    return default if default is not None else {}


def _save(name, obj):
    json.dump(obj, open(os.path.join(CACHE, name), "w", encoding="utf-8"), ensure_ascii=False)


def _item_dir(name):
    d = os.path.join(CACHE, name)
    os.makedirs(d, exist_ok=True)
    return d


def _item_save(name, key, obj):
    json.dump(obj, open(os.path.join(_item_dir(name), str(key) + ".json"), "w", encoding="utf-8"),
              ensure_ascii=False)


def _item_load(name):
    d = _item_dir(name)
    out = {}
    for fn in os.listdir(d):
        if fn.endswith(".json"):
            try:
                out[fn[:-5]] = json.load(open(os.path.join(d, fn), encoding="utf-8"))
            except Exception:
                pass
    return out


# ---------------------------------------------------------------- 阶段1：华富新股清单
def fetch_upcoming(months=14):
    cache = _cache("up.json", {})
    today = _bj_today()
    for i in range(int(months) + 2):
        d1 = today - datetime.timedelta(days=int(i * 30.5))
        d0 = today - datetime.timedelta(days=int((i + 1) * 30.5))
        u = ("https://www.quamnet.com/api/v1/ipo/upcomingIpo?startDate=%s&endDate=%s"
             % (d0.strftime("%Y-%m-%d"), d1.strftime("%Y-%m-%d")))
        try:
            req = urllib.request.Request(u, headers={"User-Agent": UA, "Accept": "application/json",
                                                     "Referer": "https://www.quamnet.com/ipo"})
            arr = json.loads(urllib.request.urlopen(req, timeout=30).read().decode("utf-8", "ignore"))
            for x in arr:
                code = str(x.get("code", "")).zfill(5)
                if not code or code == "00000":
                    continue
                cache[code] = {
                    "code": code,
                    "name": x.get("name_zh_cn") or x.get("name_zh_tw") or x.get("name_en_us") or "",
                    "issue": x.get("issue_price"),
                    "pmin": x.get("min_issue_price"), "pmax": x.get("max_issue_price"),
                    "lot": x.get("lot_size"), "entry": x.get("one_lot_amount"),
                    "listing_date": x.get("listing_date"),
                    "start_date": x.get("start_date"), "end_date": x.get("end_date"),
                }
            print("[up] %s~%s -> %d" % (d0, d1, len(arr)))
        except Exception as e:  # noqa
            print("[up] %s~%s 失败 %r" % (d0, d1, e))
        time.sleep(0.25)
    _save("up.json", cache)
    return cache


def fetch_perf(months=14):
    cache = _cache("perf.json", {})
    today = _bj_today()
    for i in range(int(months) + 2):
        d1 = today - datetime.timedelta(days=int(i * 30.5))
        d0 = today - datetime.timedelta(days=int((i + 1) * 30.5))
        u = ('https://www.quamnet.com/api/v1/ipo/ipoPerformance?startDate=%22'
             + d0.strftime("%Y-%m-%dT16:00:00.000Z") + '%22&endDate=%22'
             + d1.strftime("%Y-%m-%dT16:00:00.000Z") + '%22&realtime=false')
        try:
            req = urllib.request.Request(u, headers={"User-Agent": UA, "Accept": "application/json",
                                                     "Referer": "https://www.quamnet.com/ipo/ipoMorePerformance"})
            arr = json.loads(urllib.request.urlopen(req, timeout=35).read().decode("utf-8", "ignore"))
            if not isinstance(arr, list):
                continue
            for x in arr:
                cache[str(x.get("stock_code", "")).zfill(5)] = {
                    "issue": x.get("issue_price"), "latest": x.get("latest_price"),
                    "diff": x.get("diff_in_percentage"), "listing_date": x.get("listing_date")}
        except Exception as e:  # noqa
            print("[perf] 失败 %r" % e)
        time.sleep(0.2)
    _save("perf.json", cache)
    return cache


# ---------------------------------------------------------------- 阶段2：首日行情
def fetch_klines(codes):
    cache = _item_load("kline")
    todo = [c for c in codes if c not in cache]
    print("[kline] 待取 %d 只" % len(todo))

    def one(c):
        try:
            raw = eng._get(KLINE % str(c).zfill(5), timeout=20, retries=1).decode("utf-8", "ignore")
            d = json.loads(raw)["data"]["hk" + str(c).zfill(5)]
            rows = d.get("day") or d.get("qfqday") or []
            if rows:
                r = rows[0]
                v = {"date": r[0], "open": float(r[1]), "close": float(r[2]),
                     "high": float(r[3]), "low": float(r[4])}
                _item_save("kline", c, v)
                return c, v
        except Exception:
            pass
        return c, None

    with ThreadPoolExecutor(max_workers=10) as ex:
        list(ex.map(one, todo))
    cache = _item_load("kline")
    print("[kline] 完成，累计 %d 只" % len([k for k, v in cache.items() if v]))
    return cache


# ---------------------------------------------------------------- 阶段3：港交所招股公告
def fetch_ann(months=14):
    cache = _cache("ann.json", [])
    have = set((a.get("code"), a.get("title")) for a in cache)
    today = _bj_today()
    for i in range(int(months) + 2):
        d1 = today - datetime.timedelta(days=int(i * 30.5))
        d0 = today - datetime.timedelta(days=int((i + 1) * 30.5))
        q = {"sortDir": "0", "sortByOptions": "DateTime", "category": "0", "market": "SEHK",
             "stockId": "-1", "documentType": "-1", "fromDate": d0.strftime("%Y%m%d"),
             "toDate": d1.strftime("%Y%m%d"), "searchType": "1", "rowRange": "800", "lang": "zh",
             "t1code": "10000", "t2Gcode": "5", "t2code": "-2"}
        try:
            raw = eng._get(SEARCH + "?" + urllib.parse.urlencode(q), timeout=40, retries=2).decode("utf-8", "ignore")
            j = json.loads(raw)
            res = j.get("result")
            arr = json.loads(res) if res and res != "null" else []
            for x in arr:
                title = re.sub(r"<[^>]+>", "", x.get("TITLE", "") or "").strip()
                code = (x.get("STOCK_CODE", "") or "").split("<br/>")[0].strip()
                link = x.get("FILE_LINK", "") or ""
                link = eng.BASE + link if link.startswith("/") else link
                if (code, title) not in have:
                    cache.append({"code": code, "title": title, "date": x.get("DATE_TIME", ""), "link": link})
                    have.add((code, title))
        except Exception as e:  # noqa
            print("[ann] 失败 %r" % e)
        time.sleep(0.25)
    _save("ann.json", cache)
    return cache


def _dl_pdf(link, timeout=25):
    name = link.split("/")[-1]
    p = os.path.join(PDF_DIR, name)
    if os.path.exists(p) and os.path.getsize(p) > 1200:
        return p
    try:
        data = eng._get(link, timeout=timeout, retries=1)
    except Exception:
        return None
    if not data or len(data) < 1200:
        return None
    try:
        open(p, "wb").write(data)
    except Exception:
        return None
    return p


def _parse_pdf_pages(path, npages=5):
    import pdfplumber
    try:
        with pdfplumber.open(path) as pdf:
            return "\n".join((pg.extract_text() or "") for pg in pdf.pages[:npages])
    except Exception:
        return ""


def fetch_offers(anns, codes):
    cache = _item_load("offer")
    latest = {}
    for a in anns:
        if eng.classify(a["title"]) != "offer":
            continue
        c = a["code"]
        if c not in codes:
            continue
        if c not in latest or eng._ann_ts(a) > eng._ann_ts(latest[c]):
            latest[c] = a
    todo = [c for c in latest if c not in cache]
    print("[offer] 待解析 %d 只" % len(todo))

    def one(c):
        a = latest[c]
        p = _dl_pdf(a["link"])
        if not p:
            _item_save("offer", c, {"_err": "download"})
            return c
        txt = _parse_pdf_pages(p, 5)
        try:
            v = eng.parse_offer(txt)
        except Exception as e:  # noqa
            v = {"_err": str(e)[:60]}
        _item_save("offer", c, v)
        return c

    with ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(one, todo))
    cache = _item_load("offer")
    print("[offer] 完成 %d 只" % len([1 for v in cache.values() if not v.get("_err")]))
    return cache


def fetch_results(codes):
    """仅为缺少最终发售价的标的补抓配发结果公告。"""
    cache = _item_load("result")
    todo = [c for c in codes if c not in cache]
    if not todo:
        return cache
    anns = _cache("ann.json", [])

    def get_link(c):
        cand = [a for a in anns if a["code"] == c and eng.classify(a["title"]) == "result"]
        if not cand:
            return None
        return max(cand, key=eng._ann_ts)["link"]

    def one(c):
        link = get_link(c)
        if not link:
            _item_save("result", c, {"_err": "nolink"})
            return c
        p = _dl_pdf(link)
        if not p:
            _item_save("result", c, {"_err": "download"})
            return c
        try:
            v = eng.parse_result(_parse_pdf_pages(p, 8))
        except Exception:
            v = {"_err": "parse"}
        _item_save("result", c, v)
        return c

    with ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(one, todo))
    return _item_load("result")


# ---------------------------------------------------------------- 阶段4：华富保荐人/超购
_SP_RE = re.compile(r"保薦人[為为：:]\s*([^；;。，,\n（(]{2,40}?)(?=[；;。，,（(]|安排行|$)")
_SUB_RE = re.compile(r"超額認購\s*([\d,\.]+)\s*倍")
_WIN_RE = re.compile(r"一手中韱率\s*([\d\.]+)\s*%")


def fetch_meta():
    cache = _cache("meta.json", {})
    for kw in ("今起招股", "新股情報", "招股", "孖展", "超購"):
        try:
            body = json.dumps({"keyword": kw, "limit": 60}).encode("utf-8")
            req = urllib.request.Request(QUAM, data=body, headers=QUAM_HDR)
            d = json.loads(urllib.request.urlopen(req, timeout=40).read().decode("utf-8", "ignore"))
        except Exception as e:  # noqa
            print("[meta] %s 失败 %r" % (kw, e))
            continue
        for a in d.get("items", []):
            title = a.get("title") or ""
            txt = re.sub(r"<[^>]+>", " ", a.get("body") or "")
            txt = (txt.replace("&lt;", "<").replace("&gt;", ">").replace("&nbsp;", " ")
                   .replace("&amp;", "&"))
            txt = re.sub(r"\s+", " ", txt)
            codes = re.findall(r"\((\d{5})\)", title) + re.findall(r"[（(](\d{5})[）)]", txt)
            if not codes:
                continue
            msp, msub, mwin = _SP_RE.search(txt), _SUB_RE.search(txt), _WIN_RE.search(txt)
            for c in set(codes):
                r = cache.setdefault(c, {})
                if msp and not r.get("sp"):
                    r["sp"] = msp.group(1).strip()
                if msub and not r.get("sub"):
                    try:
                        r["sub"] = float(msub.group(1).replace(",", ""))
                    except Exception:
                        pass
                if mwin and not r.get("win"):
                    try:
                        r["win"] = float(mwin.group(1))
                    except Exception:
                        pass
        time.sleep(0.2)
    _save("meta.json", cache)
    print("[meta] %d 只" % len(cache))
    return cache


# ---------------------------------------------------------------- 组装
def _ff(x):
    try:
        return float(str(x).replace(",", ""))
    except Exception:
        return None


def build_history(months=14):
    up = fetch_upcoming(months)
    perf = fetch_perf(months)
    codes = list(up.keys())
    anns = fetch_ann(months)
    offers = fetch_offers(anns, codes)
    klines = fetch_klines(codes)
    meta = fetch_meta()
    # 抓配发结果公告：补齐最终发售价、公开发售超购倍数、上市时已发行股份
    results = fetch_results(codes)
    # 保荐人：优先公告正则，其次公司名字典，其次华富文章
    spmap = _cache("sponsor.json", {})
    sp_by_code = {}
    for a in anns:
        fn = (a.get("link") or "").split("/")[-1]
        v = spmap.get(fn)
        if v and len(v) >= len(sp_by_code.get(a["code"], [])):
            sp_by_code[a["code"]] = v

    items = []
    for c in codes:
        u = up[c]
        o = offers.get(c) or {}
        pf = perf.get(c) or {}
        r = results.get(c) or {}
        issue = _ff(pf.get("issue")) or _ff(r.get("final_price")) or _ff(o.get("price_cap"))
        pmin = _ff(o.get("price_floor")) or _ff(u.get("pmin"))
        pmax = _ff(o.get("price_cap")) or _ff(u.get("pmax"))
        if issue is None and pmin and pmax and pmin == pmax:
            issue = pmax
        if issue is None:
            issue = ISSUE_PRICE_FIX.get(str(c).zfill(5))
        lot = o.get("lot") or u.get("lot")
        shares = _ff(o.get("offer_shares"))
        sp = (o.get("sponsor") or "、".join(sp_by_code.get(c, []))
              or (meta.get(c, {}) or {}).get("sp") or "").strip()
        # 繁体转简体不做，保留原文即可
        d1 = klines.get(c) or {}
        fo = fc = hi = lo = None
        if issue and d1:
            fo = round((d1["open"] / issue - 1) * 100, 2)
            fc = round((d1["close"] / issue - 1) * 100, 2)
            hi = round((d1["high"] / issue - 1) * 100, 2)
            lo = round((d1["low"] / issue - 1) * 100, 2)
        entry = round(lot * issue * 1.01008, 0) if (lot and issue) else (round(_ff(u.get("entry")), 0) if _ff(u.get("entry")) else None)
        rng = None
        if pmax and pmin and pmin > 0 and pmax > pmin:
            rng = round((pmax - pmin) / pmin * 100, 2)
        listing = None
        if pf.get("listing_date"):
            listing = datetime.datetime.fromtimestamp(pf["listing_date"]).strftime("%Y-%m-%d")
        elif u.get("listing_date"):
            listing = datetime.datetime.fromtimestamp(u["listing_date"]).strftime("%Y-%m-%d")
        elif d1.get("date"):
            listing = d1["date"]
        items.append({
            "code": c, "name": u.get("name") or o.get("company") or "",
            "listing": listing,
            "issue": round(issue, 3) if issue else None,
            "pmin": pmin, "pmax": pmax, "rng": rng,
            "lot": lot, "entry": entry, "shares": shares,
            "funds": (round(issue * shares, 0) if (issue and shares) else None),
            "gs": bool(o.get("greenshoe")), "cs": bool(o.get("cornerstone")),
            "mb": bool(o.get("mechanism_b")), "old": bool(o.get("has_oldshares")),
            "stab": bool(o.get("stabilizing")),
            "sp": sp, "tier": (eng.sponsor_tier(sp) if sp else ""),
            "fo": fo, "fc": fc, "hi": hi, "lo": lo,
            "latest": _ff(pf.get("latest")), "diff": _ff(pf.get("diff")),
            "sub": ((meta.get(c) or {}).get("sub") or (r.get("hk_oversub") if r else None)),
            "win": (meta.get(c, {}) or {}).get("win"),
            "mktcap": (round(_ff(r.get("total_shares")) * issue, 0)
                       if (r and _ff(r.get("total_shares")) and issue) else None),
        })

    items.sort(key=lambda x: (x.get("listing") or ""), reverse=True)
    valid = [x for x in items if x.get("fc") is not None and x.get("issue")]

    def stat(rows):
        n = len(rows)
        if not n:
            return {"n": 0}
        fc = sorted(x["fc"] for x in rows)
        med = fc[n // 2] if n % 2 else round((fc[n // 2 - 1] + fc[n // 2]) / 2, 2)
        opens = [x["fo"] for x in rows if x.get("fo") is not None]
        return {"n": n, "up": len([v for v in fc if v > 0]), "down": len([v for v in fc if v < 0]),
                "flat": len([v for v in fc if v == 0]),
                "break_rate": round(len([v for v in fc if v < 0]) / n * 100, 1),
                "avg": round(sum(fc) / n, 2), "med": med,
                "avg_open": round(sum(opens) / len(opens), 2) if opens else None,
                "best": {"code": max(rows, key=lambda x: x["fc"])["code"],
                         "name": max(rows, key=lambda x: x["fc"])["name"],
                         "fc": max(x["fc"] for x in rows)},
                "worst": {"code": min(rows, key=lambda x: x["fc"])["code"],
                          "name": min(rows, key=lambda x: x["fc"])["name"],
                          "fc": min(x["fc"] for x in rows)}}

    by_month = {}
    for x in valid:
        if x.get("listing"):
            by_month.setdefault(x["listing"][:7], []).append(x)
    out = {
        "generated_at": _bj_now(),
        "source": "港交所披露易「新上市」公告 + 腾讯港股日K（未复权） + 华富财经",
        "window": {"from": (valid[-1]["listing"] if valid else None),
                   "to": (valid[0]["listing"] if valid else None),
                   "months": months, "n": len(items), "n_valid": len(valid)},
        "market": stat(valid),
        "by_month": [{"ym": k, **stat(v)} for k, v in sorted(by_month.items())],
        "items": items,
    }
    p = os.path.join(HERE, "hk_ipo_history.json")
    json.dump(out, open(p, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("[hist] 写出 %s：样本 %d，有效首日 %d，破发率 %.1f%%，首日均 %.2f%%"
          % (p, len(items), len(valid), out["market"].get("break_rate", 0), out["market"].get("avg", 0)))
    print("[hist] 保荐人可得 %d 只，超购可得 %d 只"
          % (len([x for x in items if x["sp"]]), len([x for x in items if x["sub"]])))
    return out

_TPL = r'''<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>__TITLE__</title>
<style>__CSS__</style>
</head>
<body>

<div class="topbar">
  <div class="wrap topbar-in">
    <div class="brand">
      <span class="brand-mark">新</span>
      <span class="brand-txt">港股打新 · 新股速遞</span>
      <span class="brand-sub">IPO SCORING &amp; ALLOTMENT DESK</span>
    </div>
    <div class="top-actions">
      <span class="update-time" id="updateTime"></span>
      <button class="btn-copy" id="btnCopy" type="button" title="把本期各股评分、申购建议与关键节点拼成一段文字，复制后可直接分享">
        <svg viewBox="0 0 24 24" width="15" height="15" aria-hidden="true"><path fill="currentColor" d="M16 1H4a2 2 0 0 0-2 2v14h2V3h12V1zm3 4H8a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h11a2 2 0 0 0 2-2V7a2 2 0 0 0-2-2zm0 16H8V7h11v14z"/></svg>
        <span class="bc-txt">复制要点</span>
      </button>
      <button class="btn-refresh" id="btnRefresh" type="button">
        <svg viewBox="0 0 24 24" width="15" height="15" aria-hidden="true"><path fill="currentColor" d="M12 5V2L7 6l5 4V7a5 5 0 1 1-5 5H5a7 7 0 1 0 7-7z"/></svg>
        刷新数据
      </button>
    </div>
  </div>
</div>

<header class="hero">
  <div class="wrap" id="hero"></div>
</header>

<div class="wrap tabs-row"><div class="stock-tabs" id="stockTabs"></div><button class="year-entry" id="yearEntry" type="button"><span class="ye-ic">▦</span>2026 全年总览</button></div>

<div class="wrap"><div id="calendar"></div></div>

<div class="wrap"><div id="grey"></div></div>

<main class="wrap">

  <section id="sec-detail">
    <div class="sec-head">
      <h2><span class="no">01</span>新股速遞 · 评分详情</h2>
      <span class="sec-tag" id="detailTag"></span>
    </div>
    <div id="detail"></div>
  </section>

  <section id="sec-sim">
    <div class="sec-head">
      <h2><span class="no">02</span>打新情景模拟器</h2>
      <span class="sec-tag">拖动滑块 · 实时重算</span>
    </div>
    <p class="sec-note">拖动下方滑块预演变量变化：<b>认购（孖展）倍数</b>越高，市场热度分上升、但拥挤扣分同步加大、一手中签率下降；<b>同期新股</b>越多，孖展额度与资金越被摊薄。据此实时重算成色分、入场分、中签率与单手期望收益，帮助判断「值不值得打、现在还能不能打」。</p>
    <div id="sim"></div>
  </section>

  <section id="sec-lottery">
    <div class="sec-head">
      <h2><span class="no">03</span>IPO 中签率预测</h2>
      <span class="sec-tag">情景测算 · 非保证中签结果</span>
    </div>
    <p class="sec-note">依据香港公开发售「优先保证一手、余股按申购比例分配」的红鞋原则建模，用认购倍数情景测算各申购手数下的<b>至少获配 1 手机率</b>与期望获配手数。倍数越高、申购越拥挤，中签率越低；申购手数越多中签率越高但边际递减。最终以配发结果公告为准。</p>
    <div id="lottery"></div>
  </section>

  <section id="sec-history">
    <div class="sec-head">
      <h2><span class="no">04</span>历史数据 · 胜率与形态分析</h2>
      <span class="sec-tag" id="histTag"></span>
    </div>
    <p class="sec-note">把最近约一年的港股新股历史表现汇总成 <b>可点击、可对比</b> 的样本库：左侧选维度（保荐人 / 基石投资 / 行业 / 发行规模 / 估值 / 招股热度 / 上市月份 / 认购档期），右侧看该维度下各分组的 <b>样本数、首日胜率、首日平均振幅、暗盘表现、破发率</b> 以及入通情况。作用是把八维评分里「凭经验给分」的部分换成历史统计锚点，让评分更规范。</p>
    <div id="history"></div>
  </section>

  <section id="sec-list">
    <div class="sec-head">
      <h2><span class="no">05</span>打新机会一览</h2>
      <div class="list-actions">
        <div class="tabs" id="tabs"></div>
        <button class="btn-csv" id="btnCsv" type="button">导出 CSV</button>
      </div>
    </div>
    <p class="sec-note" id="list-note"></p>
    <div id="tblarea"></div>
  </section>

  <section id="sec-method">
    <div class="sec-head">
      <h2><span class="no">06</span>八维评分模型</h2>
      <span class="sec-tag">每维 20–100 分 · 加权求和</span>
    </div>
    <div class="mgrid" id="mgrid"></div>
    <details class="rules">
      <summary>展开查看分档细则</summary>
      <div class="rb" id="rules-body"></div>
    </details>
    <details class="rules" style="margin-top:10px">
      <summary>展开查看中签率模型口径</summary>
      <div class="rb" id="lottery-rules"></div>
    </details>
  </section>

  <section id="sec-playbook">
    <div class="sec-head">
      <h2><span class="no">07</span>打新实操手册</h2>
      <span class="sec-tag">申购 · 卖出 · 风控</span>
    </div>
    <div class="pgrid" id="pgrid"></div>
  </section>

  <section id="sec-risk">
    <div class="sec-head"><h2><span class="no">08</span>使用须知与免责声明</h2></div>
    <div class="risk" id="risk-body"></div>
  </section>

</main>

<footer id="foot"></footer>

<div class="modal-mask" id="modalMask" hidden>
  <div class="modal" role="dialog" aria-modal="true" aria-label="刷新数据">
    <div class="modal-h">
      <span id="modalTitle">刷新数据</span>
      <button class="modal-x" id="modalX" type="button" aria-label="关闭">×</button>
    </div>
    <div class="modal-b" id="modalBody"></div>
  </div>
</div>

<script>window.__IPO_DATA__ = /*__DATA__*/;</script>
<script>window.__IPO_HIST__ = /*__HIST__*/;</script>
<script>window.__IPO_GREY__ = /*__GREY__*/;</script>
<!-- 内置抓取引擎（与离线引擎同源，供页面内一键刷新；pdf.js 于刷新时按需联网加载） -->
<script>/*__ENGINE_CORE__*/</script>
<script>/*__ENGINE_RUNNER__*/</script>
<script>__JS__</script>
</body>
</html>'''

_CSS = r'''/*
   港股打新 · 新股速遞 —— 视觉层（v3 · 精修版）
   全部类名与结构保持与前端逻辑一致，仅升级视觉与交互。
   ============================================================================ */
:root{
  --bg:#F5F7FC; --bg2:#EDF1F9;
  --panel:#FFFFFF; --panel2:#F7F9FE;
  --line:#E6EAF4; --line2:#EFF2F9;
  --ink:#1B2437; --ink2:#525E72; --ink3:#6E7A8F;
  --brand:#2F55E8; --brand2:#2C83D6; --brandD:#2438C4;
  --teal:#0FA3B4;
  --brandS:#EBF0FF; --brandS2:#E4F0FC;
  --gold:#D88A0F; --goldS:#FCF3E3;
  --pos:#D0342E; --posS:#FCECEB;
  --green:#15A05E; --greenS:#E8F7EF;
  --shadow:0 1px 2px rgba(20,30,60,.04),0 12px 30px rgba(20,30,60,.06);
  --shadow-sm:0 1px 2px rgba(20,30,60,.05);
  --shadow-lg:0 24px 56px rgba(20,30,60,.14);
  --r-lg:22px; --r-md:16px; --r-sm:12px;
  --sans:'PingFang SC','MiSans','HarmonyOS Sans SC','OPPO Sans','Source Han Sans SC','Noto Sans SC','Microsoft YaHei UI','Microsoft YaHei','微软雅黑',-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;
  --mono:'Microsoft YaHei UI','Microsoft YaHei','PingFang SC','MiSans',ui-monospace,'SF Mono',Menlo,Consolas,monospace;
}
*{box-sizing:border-box;}
html{scroll-behavior:smooth;}
body{
  margin:0;color:var(--ink);font-family:var(--sans);line-height:1.78;letter-spacing:.006em;
  background:
    radial-gradient(1100px 460px at 90% -140px, #E8F0FF, transparent 62%),
    radial-gradient(860px 400px at -10% -90px, #E4F5F8, transparent 58%),
    var(--bg);
  -webkit-font-smoothing:antialiased;text-rendering:optimizeLegibility;
  font-variant-numeric:tabular-nums;min-height:100vh;font-size:15.5px;
}
.wrap{max-width:1200px;margin:0 auto;padding:0 24px;}
.num{font-family:var(--mono);}

/* ---------- topbar ---------- */
.topbar{position:sticky;top:0;z-index:50;background:rgba(255,255,255,.86);backdrop-filter:blur(14px) saturate(1.4);
  border-bottom:1px solid var(--line);box-shadow:0 1px 0 rgba(255,255,255,.6) inset,0 8px 24px -18px rgba(20,30,60,.4);}
.topbar-in{display:flex;align-items:center;justify-content:space-between;height:66px;gap:14px;}
.brand{display:flex;align-items:center;gap:12px;min-width:0;}
.brand-mark{width:36px;height:36px;border-radius:12px;background:linear-gradient(140deg,var(--brand),var(--teal));color:#fff;
  display:grid;place-items:center;font-weight:800;font-size:18px;flex:none;box-shadow:0 8px 18px rgba(47,85,232,.32),0 1px 0 rgba(255,255,255,.4) inset;}
.brand-txt{font-weight:800;font-size:17.5px;letter-spacing:.01em;white-space:nowrap;}
.brand-sub{font-size:10.5px;letter-spacing:.18em;color:var(--ink3);font-weight:700;white-space:nowrap;}
@media(max-width:640px){.brand-sub{display:none;}}
.top-actions{display:flex;align-items:center;gap:11px;flex:none;}
.update-time{font-size:12.5px;color:var(--ink3);white-space:nowrap;}
@media(max-width:560px){.update-time{display:none;}}
.btn-refresh{display:inline-flex;align-items:center;gap:7px;font-family:var(--sans);font-size:14px;font-weight:700;color:#fff;
  background:linear-gradient(140deg,var(--brand),var(--brand2));border:none;border-radius:999px;padding:10px 19px;cursor:pointer;
  box-shadow:0 8px 20px rgba(47,85,232,.28),0 1px 0 rgba(255,255,255,.28) inset;transition:.18s cubic-bezier(.4,0,.2,1);white-space:nowrap;}
.btn-refresh:hover{transform:translateY(-1.5px);box-shadow:0 12px 26px rgba(47,85,232,.36);}
.btn-refresh:active{transform:translateY(0);}
.btn-refresh:disabled{opacity:.6;cursor:wait;transform:none;}
.btn-refresh svg{animation:none;}
.btn-refresh.busy svg{animation:spin 1s linear infinite;}
@keyframes spin{to{transform:rotate(360deg);}}
.btn-copy{display:inline-flex;align-items:center;gap:7px;font-family:var(--sans);font-size:14px;font-weight:700;color:var(--brand);
  background:#fff;border:1.5px solid var(--line);border-radius:999px;padding:9px 17px;cursor:pointer;
  box-shadow:var(--shadow-sm);transition:.18s cubic-bezier(.4,0,.2,1);white-space:nowrap;}
.btn-copy:hover{border-color:var(--brand);color:var(--brandD);transform:translateY(-1.5px);box-shadow:0 10px 22px rgba(47,85,232,.16);}
.btn-copy:active{transform:translateY(0);}
.btn-copy.flash{background:var(--greenS);border-color:var(--green);color:#0F7A45;}
@media(max-width:600px){.btn-copy{padding:9px 11px;}.btn-copy .bc-txt{display:none;}}
.copy-status{font-weight:700;font-size:13.5px;border-radius:10px;padding:9px 13px;}
.copy-status.ok{color:#0F7A45;background:var(--greenS);}
.copy-status.warn{color:#96600A;background:var(--goldS);}
.copy-box{width:100%;height:270px;margin-top:12px;font-family:var(--mono);font-size:12.5px;line-height:1.62;color:var(--ink);
  background:var(--panel2);border:1px solid var(--line);border-radius:12px;padding:12px 13px;resize:vertical;
  white-space:pre-wrap;overflow:auto;box-sizing:border-box;}
.copy-box:focus{outline:none;border-color:var(--brand);box-shadow:0 0 0 3px var(--brandS);}

/* ---------- hero ---------- */
.hero{padding:30px 0 4px;}
.hero-card{border-radius:26px;padding:30px 32px;color:#fff;position:relative;overflow:hidden;
  background:linear-gradient(120deg,#2F55E8 0%,#2E6FD6 44%,#0FA3B4 100%);box-shadow:0 24px 52px rgba(38,80,190,.26);}
.hero-card::before{content:'';position:absolute;inset:0;
  background-image:linear-gradient(rgba(255,255,255,.05) 1px,transparent 1px),linear-gradient(90deg,rgba(255,255,255,.05) 1px,transparent 1px);
  background-size:34px 34px;mask-image:radial-gradient(120% 120% at 82% 0%,#000 20%,transparent 72%);-webkit-mask-image:radial-gradient(120% 120% at 82% 0%,#000 20%,transparent 72%);}
.hero-card::after{content:'';position:absolute;right:-70px;top:-90px;width:340px;height:340px;border-radius:50%;
  background:radial-gradient(circle,rgba(255,255,255,.22),transparent 68%);}
.hero-eyebrow{display:flex;align-items:center;gap:9px;font-size:12px;letter-spacing:.2em;font-weight:800;opacity:.94;position:relative;z-index:1;}
.hero-eyebrow .live{width:8px;height:8px;border-radius:50%;background:#fff;box-shadow:0 0 0 4px rgba(255,255,255,.22);}
.hero-title{font-size:clamp(26px,3.8vw,38px);font-weight:900;margin:14px 0 10px;letter-spacing:-.012em;position:relative;z-index:1;text-shadow:0 2px 12px rgba(12,30,80,.18);}
.hero-lede{max-width:840px;font-size:15px;opacity:.96;margin:0;line-height:1.82;position:relative;z-index:1;}
.hero-kpis{display:grid;grid-template-columns:repeat(2,1fr);gap:13px;margin-top:24px;position:relative;z-index:1;}
@media(min-width:760px){.hero-kpis{grid-template-columns:repeat(4,1fr);}}
.hkpi{background:rgba(255,255,255,.15);border:1px solid rgba(255,255,255,.26);border-radius:17px;padding:14px 16px;
  backdrop-filter:blur(6px);transition:transform .2s cubic-bezier(.4,0,.2,1),box-shadow .2s,background .2s;}
.hkpi:hover{transform:translateY(-3px);box-shadow:0 14px 30px rgba(10,26,70,.2);background:rgba(255,255,255,.22);}
.hkpi .k{font-size:12px;opacity:.88;}
.hkpi .v{font-family:var(--mono);font-size:28px;font-weight:800;line-height:1.24;margin-top:3px;}
.hkpi .v small{font-size:13px;font-weight:600;opacity:.9;margin-left:2px;font-family:var(--sans);}
.hkpi .s{font-size:12px;opacity:.88;margin-top:2px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}

/* ---------- stock tabs ---------- */
.stock-tabs{display:flex;flex-wrap:wrap;gap:9px;padding:20px 0 2px;max-height:none;}
.stock-tab{flex:none;display:flex;align-items:center;gap:8px;font-family:var(--sans);font-size:14px;font-weight:700;
  color:var(--ink2);background:var(--panel);border:1px solid var(--line);border-radius:999px;padding:10px 19px;cursor:pointer;
  box-shadow:var(--shadow-sm);transition:.16s cubic-bezier(.4,0,.2,1);white-space:nowrap;}
.stock-tab .st-code{font-family:var(--mono);font-size:12.5px;color:var(--ink3);font-weight:600;}
.stock-tab:hover{border-color:#C2D0F7;color:var(--ink);transform:translateY(-1px);box-shadow:0 8px 18px rgba(20,30,60,.08);}
.stock-tab[aria-selected="true"]{background:linear-gradient(140deg,var(--brand),var(--brand2));border-color:transparent;color:#fff;box-shadow:0 9px 22px rgba(47,85,232,.32);}
.stock-tab[aria-selected="true"] .st-code{color:rgba(255,255,255,.85);}
.stock-tab .st-dot{width:7px;height:7px;border-radius:50%;background:var(--ink3);}
.stock-tab[aria-selected="true"] .st-dot{background:#fff;}
.stock-tab .st-dot.hot{background:var(--pos);box-shadow:0 0 0 3px var(--posS);}

/* ---------- section ---------- */
main section{padding:34px 0 2px;}
.sec-head{display:flex;align-items:center;justify-content:space-between;gap:14px;flex-wrap:wrap;margin-bottom:16px;}
h2{font-size:21px;margin:0;font-weight:800;letter-spacing:-.008em;display:flex;align-items:center;gap:10px;}
h2 .no{font-family:var(--mono);font-size:12.5px;font-weight:800;color:var(--brand);background:var(--brandS);border-radius:9px;padding:3px 10px;}
.sec-tag{font-size:12px;font-weight:700;color:var(--brand);background:var(--brandS);border-radius:999px;padding:5px 13px;}
.sec-note{font-size:14px;color:var(--ink2);margin:0 0 16px;max-width:1000px;line-height:1.8;}
.sec-note b{color:var(--ink);}

/* ---------- generic card ---------- */
.card{background:var(--panel);border:1px solid var(--line);border-radius:20px;box-shadow:var(--shadow);
  transition:box-shadow .22s ease,transform .22s ease;}
.card:hover{box-shadow:0 2px 5px rgba(20,30,60,.05),0 18px 40px rgba(20,30,60,.08);}

/* ===== detail ===== */
.stock-hero{border-radius:22px;padding:26px 28px;color:#fff;position:relative;overflow:hidden;
  background:linear-gradient(120deg,#2F55E8 0%,#2E6FD6 46%,#0FA3B4 100%);box-shadow:0 18px 40px rgba(38,80,190,.22);}
.stock-hero::after{content:'';position:absolute;right:-60px;bottom:-100px;width:270px;height:270px;border-radius:50%;
  background:radial-gradient(circle,rgba(255,255,255,.18),transparent 70%);}
.sh-tags{display:flex;gap:8px;flex-wrap:wrap;position:relative;z-index:1;}
.sh-badge{font-size:12px;font-weight:700;background:rgba(255,255,255,.18);border:1px solid rgba(255,255,255,.3);border-radius:999px;padding:5px 13px;}
.sh-badge.solid{background:#fff;color:var(--brandD);border-color:#fff;}
.sh-name{font-size:30px;font-weight:900;margin:14px 0 6px;position:relative;z-index:1;letter-spacing:-.01em;text-shadow:0 2px 12px rgba(12,30,80,.18);}
.sh-price-line{font-size:14.5px;opacity:.96;position:relative;z-index:1;display:flex;flex-wrap:wrap;gap:6px 20px;}
.sh-price-line b{font-family:var(--mono);font-size:17px;font-weight:800;}

.detail-grid{display:grid;grid-template-columns:1fr;gap:16px;margin-top:16px;}
@media(min-width:940px){.detail-grid{grid-template-columns:360px 1fr;}}
.radar-card{padding:22px 20px 18px;}
.dhead{border-bottom:1px solid var(--line2);padding-bottom:13px;margin-bottom:6px;}
.dhead .dc{font-family:var(--mono);font-size:13px;color:var(--ink3);}
.dhead .dn{font-size:23px;font-weight:800;margin-top:3px;}
.dhead .dsum{font-family:var(--mono);font-size:38px;font-weight:900;line-height:1.05;}
.radar-wrap{width:100%;max-width:340px;margin:0 auto;}
.verdict-cta{display:flex;align-items:center;justify-content:center;gap:10px;margin:12px 0 2px;flex-wrap:wrap;}
.vd{font-size:13px;font-weight:800;border-radius:11px;padding:7px 16px;white-space:nowrap;}
.dims{display:flex;flex-direction:column;gap:11px;padding:18px;}
.dim{border:1px solid var(--line);border-radius:15px;padding:13px 16px;background:var(--panel2);transition:border-color .18s,box-shadow .18s;}
.dim:hover{border-color:#D4DEF6;box-shadow:0 8px 20px rgba(20,30,60,.06);}
.dim .r1{display:flex;align-items:center;justify-content:space-between;gap:12px;}
.dim .nm{font-weight:800;font-size:15px;}
.dim .w{font-size:11.5px;color:var(--brand);background:var(--brandS);border-radius:999px;padding:2px 10px;margin-left:8px;font-weight:700;}
.dim .sc{font-family:var(--mono);font-weight:800;font-size:19px;}
.dim .bar{height:8px;border-radius:99px;background:#E9EEF7;margin:9px 0 9px;overflow:hidden;}
.dim .bar i{display:block;height:100%;border-radius:99px;transition:width .5s cubic-bezier(.4,0,.2,1);}
.dim .why{font-size:13.6px;color:var(--ink2);line-height:1.72;}
.advice-box{margin:0 18px 16px;border-radius:15px;padding:14px 17px;font-size:14px;line-height:1.78;}
.advice-box b{font-weight:800;}

.block{padding:22px 24px;margin-bottom:15px;}
.block-h{display:flex;align-items:center;gap:9px;font-size:16px;font-weight:800;margin:0 0 16px;}
.block-h::before{content:'';width:4px;height:18px;border-radius:3px;background:linear-gradient(180deg,var(--brand),var(--teal));}
.block-h .en{font-size:11px;font-weight:700;color:var(--ink3);letter-spacing:.1em;margin-left:2px;}

/* timeline */
.timeline{display:grid;grid-template-columns:repeat(4,1fr);gap:8px;position:relative;}
.tl-item{text-align:center;position:relative;}
.tl-item::before{content:'';position:absolute;top:15px;left:50%;width:100%;height:2px;background:linear-gradient(90deg,var(--line),var(--line2));z-index:0;}
.tl-item:last-child::before{display:none;}
.tl-dot{position:relative;z-index:1;width:30px;height:30px;border-radius:50%;background:#fff;border:2px solid var(--brand);
  display:grid;place-items:center;margin:0 auto 9px;box-shadow:0 4px 10px rgba(47,85,232,.18);}
.tl-dot i{width:10px;height:10px;border-radius:50%;background:var(--brand);}
.tl-item.done .tl-dot{background:linear-gradient(140deg,var(--brand),var(--brand2));border-color:transparent;}
.tl-item.done .tl-dot i{background:#fff;}
.tl-date{font-family:var(--mono);font-size:14px;font-weight:800;color:var(--ink);}
.tl-label{font-size:12.5px;color:var(--ink3);margin-top:2px;}
@media(max-width:520px){.timeline{grid-template-columns:repeat(2,1fr);gap:18px 8px;}.tl-item::before{display:none;}}

/* definition list rows */
.dl{display:grid;grid-template-columns:1fr;gap:0;}
.dl-row{display:flex;justify-content:space-between;gap:18px;padding:12px 2px;border-bottom:1px dashed var(--line);font-size:14px;}
.dl-row:last-child{border-bottom:none;}
.dl-k{color:var(--ink2);flex:none;}
.dl-v{font-weight:700;text-align:right;}
.dl-v.muted{color:var(--ink3);font-weight:600;}
.dl-v .sub{display:block;font-size:12px;font-weight:600;color:var(--ink3);margin-top:2px;}
.dl-grid{display:grid;grid-template-columns:1fr;gap:0 28px;}
@media(min-width:680px){.dl-grid.two{grid-template-columns:1fr 1fr;}}

.tagrow{display:flex;flex-wrap:wrap;gap:7px;margin-top:16px;}
.pill{font-size:12.5px;border-radius:999px;padding:5px 13px;border:1px solid var(--line);color:var(--ink2);background:var(--panel2);font-weight:600;transition:.14s;}
.pill.on{color:var(--brand);border-color:#C6D4FB;background:var(--brandS);}
.pill.off{color:var(--ink3);}
.pill.warn{color:var(--gold);border-color:#F2D7A8;background:var(--goldS);}

/* margin strip */
.mg-strip{display:grid;grid-template-columns:repeat(2,1fr);gap:11px;margin-top:4px;}
@media(min-width:780px){.mg-strip{grid-template-columns:repeat(4,1fr);}}
.mg-strip>div:last-child{grid-column:1/-1;}
@media(min-width:1000px){.mg-strip{grid-template-columns:repeat(5,1fr);}.mg-strip>div:last-child{grid-column:auto;}}
.mg-card{border:1px solid var(--line);border-radius:15px;background:linear-gradient(180deg,#FFFFFF,var(--panel2));padding:14px 16px;box-shadow:var(--shadow-sm);}
.mg-card .k{font-size:12px;color:var(--ink3);}
.mg-card .v{font-family:var(--mono);font-size:23px;font-weight:800;color:var(--brandD);margin-top:2px;}
.mg-card .v small{font-size:12px;font-weight:600;color:var(--ink2);font-family:var(--sans);margin-left:2px;}
.mg-card .s{font-size:11.5px;color:var(--ink3);margin-top:2px;}
.mg-note{font-size:13px;color:var(--ink2);margin-top:12px;line-height:1.78;background:var(--panel2);border:1px dashed var(--line);border-radius:13px;padding:12px 15px;}
.mg-brokers{margin-top:14px;border:1px solid var(--line);border-radius:15px;padding:15px 17px;background:#fff;}
.mg-brokers-h{display:flex;align-items:center;justify-content:space-between;gap:10px;font-size:13.5px;font-weight:800;color:var(--ink);margin-bottom:11px;flex-wrap:wrap;}
.mg-brokers-h span{font-size:11.5px;font-weight:600;color:var(--ink3);}
.mb-row{display:grid;grid-template-columns:84px 1fr 96px;align-items:center;gap:10px;margin:7px 0;}
.mb-n{font-size:13px;color:var(--ink2);font-weight:700;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.mb-track{height:9px;border-radius:99px;background:#EDF1F8;overflow:hidden;display:block;}
.mb-track i{display:block;height:100%;border-radius:99px;background:linear-gradient(90deg,var(--brand),var(--brand2));transition:width .5s ease;}
.mb-track.o i{background:linear-gradient(90deg,#B9C4D6,#D8E0EC);}
.mb-v{font-size:13px;font-weight:800;color:var(--ink);text-align:right;white-space:nowrap;}
.mb-v small{font-size:11px;font-weight:600;color:var(--ink3);margin-left:1px;}
.mb-row.other .mb-n{color:var(--ink3);font-weight:600;}
.mg-brokers-f{margin-top:11px;padding-top:11px;border-top:1px dashed var(--line);font-size:12.5px;color:var(--ink3);}
.mg-brokers-f b{color:var(--brandD);font-family:var(--mono);font-size:14px;margin:0 2px;}
.lc-preset.real{border-color:var(--brand);color:var(--brand);background:var(--brandS);}

/* use of proceeds */
.useof{margin-top:4px;}
.useof-row{display:grid;grid-template-columns:1fr auto;gap:6px 12px;font-size:13.5px;margin:10px 0;}
.useof-track{grid-column:1/-1;height:8px;border-radius:99px;background:#EDF1F8;overflow:hidden;}
.useof-track i{display:block;height:100%;border-radius:99px;background:linear-gradient(90deg,var(--brand),var(--teal));}

/* ===== lottery ===== */
.lot-controls{display:flex;flex-wrap:wrap;gap:10px;align-items:center;margin-bottom:16px;}
.lc-group{display:flex;align-items:center;gap:7px;background:var(--panel);border:1px solid var(--line);border-radius:999px;padding:6px 6px 6px 15px;box-shadow:var(--shadow-sm);}
.lc-group label{font-size:13px;color:var(--ink2);font-weight:700;white-space:nowrap;}
.lc-group input{width:88px;font-family:var(--mono);font-size:14px;font-weight:700;color:var(--brandD);border:1px solid var(--line);border-radius:999px;padding:6px 10px;text-align:center;outline:none;transition:.15s;}
.lc-group input:focus{border-color:var(--brand);box-shadow:0 0 0 3px var(--brandS);}
.lc-presets{display:flex;gap:6px;flex-wrap:wrap;}
.lc-preset{font-family:var(--mono);font-size:13px;font-weight:700;color:var(--ink2);background:var(--panel);border:1px solid var(--line);border-radius:999px;padding:8px 14px;cursor:pointer;transition:.15s;}
.lc-preset:hover{border-color:#C2D0F7;color:var(--brand);transform:translateY(-1px);}
.lc-preset[aria-pressed="true"]{background:var(--brand);border-color:var(--brand);color:#fff;}
.lc-switch{display:flex;align-items:center;gap:8px;font-size:13px;color:var(--ink2);font-weight:700;margin-left:auto;}
.switch{position:relative;width:42px;height:24px;flex:none;}
.switch input{opacity:0;width:0;height:0;}
.switch .sl{position:absolute;inset:0;background:#D5DCE8;border-radius:99px;cursor:pointer;transition:.18s;}
.switch .sl::before{content:'';position:absolute;width:18px;height:18px;left:3px;top:3px;background:#fff;border-radius:50%;transition:.18s;box-shadow:0 1px 3px rgba(0,0,0,.2);}
.switch input:checked + .sl{background:var(--brand);}
.switch input:checked + .sl::before{transform:translateX(18px);}

.lot-summary{display:grid;grid-template-columns:repeat(2,1fr);gap:12px;margin-bottom:16px;}
@media(min-width:820px){.lot-summary{grid-template-columns:repeat(4,1fr);}}
.ls-card{background:linear-gradient(180deg,#FFFFFF,var(--panel2));border:1px solid var(--line);border-radius:17px;padding:15px 17px;box-shadow:var(--shadow-sm);transition:transform .18s,box-shadow .18s;}
.ls-card:hover{transform:translateY(-2px);box-shadow:0 12px 26px rgba(20,30,60,.08);}
.ls-card .k{font-size:12px;color:var(--ink3);}
.ls-card .v{font-family:var(--mono);font-size:24px;font-weight:800;margin-top:2px;color:var(--brandD);}
.ls-card .v small{font-size:12.5px;font-weight:600;color:var(--ink2);font-family:var(--sans);margin-left:2px;}
.ls-card .s{font-size:11.5px;color:var(--ink3);margin-top:2px;}

.lot-table-wrap{overflow-x:auto;border:1px solid var(--line);border-radius:17px;box-shadow:var(--shadow-sm);background:var(--panel);}
table.lot{border-collapse:collapse;width:100%;min-width:660px;font-size:14px;}
table.lot thead th{position:sticky;top:0;background:var(--panel2);color:var(--ink2);font-size:12.5px;font-weight:800;letter-spacing:.02em;
  text-align:center;padding:13px 10px;border-bottom:1px solid var(--line);white-space:nowrap;}
table.lot thead th:first-child{text-align:left;}
table.lot tbody td{padding:11px 10px;border-bottom:1px solid var(--line2);text-align:center;vertical-align:middle;}
table.lot tbody td:first-child{text-align:left;}
table.lot tbody tr:hover{background:var(--panel2);}
table.lot tbody tr.group-head td{background:linear-gradient(90deg,var(--brandS),rgba(235,240,255,.3));font-weight:800;color:var(--brandD);font-size:12.5px;letter-spacing:.04em;text-align:left;}
.lot-apply{font-weight:700;color:var(--ink);}
.lot-apply .hand{font-family:var(--mono);}
.lot-apply .grp{display:block;font-size:11.5px;color:var(--ink3);font-weight:600;}
.cell{border-radius:9px;padding:6px 9px;font-family:var(--mono);font-weight:800;font-size:13.5px;line-height:1.35;}
.cell .p{display:block;}
.cell .e{display:block;font-size:11px;font-weight:600;font-family:var(--sans);opacity:.78;margin-top:1px;}
.cell.sat{background:var(--greenS)!important;color:var(--green)!important;}
.lot-foot{font-size:13px;color:var(--ink3);margin-top:12px;line-height:1.78;}
.lot-foot b{color:var(--ink2);}

/* opportunity table */
.tabs{display:flex;gap:6px;flex-wrap:wrap;}
.tab{font-family:var(--sans);font-size:13.5px;font-weight:700;padding:8px 18px;border-radius:999px;border:1px solid var(--line);background:var(--panel);color:var(--ink2);cursor:pointer;transition:.15s cubic-bezier(.4,0,.2,1);}
.tab:hover{border-color:#C2D0F7;color:var(--brand);}
.tab[aria-selected="true"]{background:linear-gradient(140deg,var(--brand),var(--brand2));border-color:transparent;color:#fff;box-shadow:0 6px 16px rgba(47,85,232,.26);}
.tbl-scroll{overflow-x:auto;border:1px solid var(--line);border-radius:20px;background:var(--panel);box-shadow:var(--shadow);}
table.oppo{border-collapse:collapse;width:100%;min-width:1000px;font-size:14px;}
table.oppo thead th{text-align:left;font-weight:800;color:var(--ink2);font-size:12.5px;letter-spacing:.03em;padding:14px 15px;background:var(--panel2);border-bottom:1px solid var(--line);white-space:nowrap;}
table.oppo tbody td{padding:13px 15px;border-bottom:1px solid var(--line2);vertical-align:middle;}
table.oppo tbody tr{cursor:pointer;transition:background .12s;}
table.oppo tbody tr:hover{background:var(--brandS);}
table.oppo tbody tr.sel{background:var(--brandS);box-shadow:inset 3px 0 0 var(--brand);}
table.oppo tbody tr:last-child td{border-bottom:none;}
.tcode{font-family:var(--mono);color:var(--ink3);font-size:13px;}
.tname{font-weight:800;}
.tstat{display:inline-block;font-size:11.5px;font-weight:700;border-radius:8px;padding:3px 10px;}
.st-hot{background:var(--posS);color:var(--pos);}
.st-mid{background:var(--goldS);color:var(--gold);}
.st-wait{background:#EEF1F6;color:var(--ink2);}
.score-cell{display:flex;align-items:center;gap:9px;min-width:130px;}
.score-bar{flex:1;height:7px;border-radius:99px;background:#E9EEF7;overflow:hidden;min-width:46px;}
.score-bar i{display:block;height:100%;border-radius:99px;transition:width .5s ease;}
.score-num{font-family:var(--mono);font-weight:800;font-size:15px;min-width:36px;text-align:right;}

/* method */
.mgrid{display:grid;grid-template-columns:1fr;gap:12px;}
@media(min-width:820px){.mgrid{grid-template-columns:repeat(4,1fr);}}
.mcard{border:1px solid var(--line);border-radius:17px;background:linear-gradient(180deg,#FFFFFF,var(--panel2));padding:17px 18px;box-shadow:var(--shadow-sm);display:flex;flex-direction:column;transition:transform .18s,box-shadow .18s;}
.mcard:hover{transform:translateY(-2px);box-shadow:0 14px 30px rgba(20,30,60,.08);}
.mcard .mw{font-size:11.5px;color:var(--brand);font-weight:800;letter-spacing:.03em;}
.mcard h3{margin:6px 0 0;font-size:16px;font-weight:800;}
.mcard p{margin:9px 0 0;font-size:13.5px;color:var(--ink2);line-height:1.72;}
.mcard .mtags{margin-top:11px;display:flex;flex-wrap:wrap;gap:6px;}
.mcard .mtag{font-size:11.5px;font-weight:700;color:var(--ink2);background:var(--panel2);border:1px solid var(--line);border-radius:999px;padding:3px 10px;}
details.rules{border:1px solid var(--line);border-radius:17px;background:var(--panel);padding:2px 20px;margin-top:14px;box-shadow:var(--shadow-sm);}
details.rules summary{cursor:pointer;font-weight:800;font-size:14.5px;padding:16px 0;list-style:none;color:var(--ink);}
details.rules summary::-webkit-details-marker{display:none;}
details.rules summary::before{content:'＋';color:var(--brand);font-weight:800;margin-right:9px;}
details.rules[open] summary::before{content:'－';}
details.rules .rb{border-top:1px solid var(--line2);padding:14px 0 18px;font-size:13.5px;color:var(--ink2);}
details.rules .rb ul{margin:0;padding-left:19px;}
details.rules .rb li{margin:9px 0;line-height:1.74;}
details.rules .rb b{color:var(--ink);}
details.rules .rb .formula{font-family:var(--mono);background:var(--panel2);border:1px solid var(--line);border-radius:8px;padding:2px 8px;color:var(--brandD);font-size:13px;}
.mgroup{border:1px solid var(--line);border-radius:15px;padding:14px 17px;margin:10px 0;background:var(--panel2);}
.mgroup .mt{font-weight:800;color:var(--ink);font-size:14.5px;display:flex;align-items:center;justify-content:space-between;gap:10px;}
.mgroup .mt .wt{font-family:var(--mono);font-size:12px;color:var(--brand);background:var(--brandS);border-radius:999px;padding:2px 10px;font-weight:800;}
.mgroup .md{font-size:13.5px;color:var(--ink2);margin-top:7px;line-height:1.74;}
.mgroup .ms{font-size:12.5px;color:var(--ink3);margin-top:7px;line-height:1.7;}
.mgroup .ms b{color:var(--ink2);}

/* playbook */
.pgrid{display:grid;grid-template-columns:1fr;gap:12px;}
@media(min-width:800px){.pgrid{grid-template-columns:repeat(2,1fr);}}
.pcard{border:1px solid var(--line);border-radius:17px;background:var(--panel);padding:19px 20px;box-shadow:var(--shadow-sm);transition:transform .18s,box-shadow .18s;}
.pcard:hover{transform:translateY(-2px);box-shadow:0 14px 30px rgba(20,30,60,.07);}
.pcard h3{margin:0 0 11px;font-size:16px;font-weight:800;display:flex;align-items:center;gap:9px;}
.pcard h3 span{font-family:var(--mono);font-size:11.5px;color:var(--brand);background:var(--brandS);border-radius:8px;padding:2px 9px;}
.pcard ul{margin:0;padding-left:18px;}
.pcard li{font-size:13.8px;color:var(--ink2);margin:9px 0;line-height:1.72;}
.pcard li b{color:var(--ink);}

.risk{border:1px solid var(--line);border-left:4px solid var(--gold);background:#FFFDF8;border-radius:0 15px 15px 0;padding:17px 20px;font-size:13.8px;color:#7A5B27;line-height:1.88;box-shadow:var(--shadow-sm);}
.risk b{color:var(--gold);}
footer{padding:34px 0 50px;color:var(--ink3);font-size:12.5px;text-align:center;line-height:1.8;}
.empty{padding:28px;color:var(--ink3);text-align:center;font-size:14px;}
.srclink{color:var(--brand2);font-size:12.5px;text-decoration:none;font-weight:700;}
.srclink:hover{text-decoration:underline;}

/* modal */
.modal-mask{position:fixed;inset:0;background:rgba(24,33,54,.46);backdrop-filter:blur(3px);z-index:100;display:grid;place-items:center;padding:20px;}
.modal-mask[hidden],.modal-mask[hidden=""]{display:none!important;}
[hidden]{display:none!important;}
.modal{width:min(500px,100%);background:#fff;border-radius:22px;box-shadow:var(--shadow-lg);overflow:hidden;}
.modal.wide{width:min(660px,100%);}
.modal-h{display:flex;align-items:center;justify-content:space-between;padding:19px 22px;border-bottom:1px solid var(--line);font-weight:800;font-size:16px;}
.modal-x{border:none;background:none;font-size:26px;line-height:1;color:var(--ink3);cursor:pointer;padding:0 4px;transition:color .15s;}
.modal-x:hover{color:var(--ink);}
.modal-b{padding:20px 22px 22px;font-size:14px;color:var(--ink2);line-height:1.8;}
.modal-b .mstep{display:flex;gap:10px;margin:13px 0;align-items:flex-start;}
.modal-b .mstep .n{flex:none;width:23px;height:23px;border-radius:50%;background:var(--brandS);color:var(--brand);font-weight:800;font-size:12.5px;display:grid;place-items:center;}
.modal-b code{font-family:var(--mono);background:var(--panel2);border:1px solid var(--line);border-radius:8px;padding:2px 9px;color:var(--brandD);font-size:13px;word-break:break-all;}
.modal-b .mbtn{display:inline-flex;margin-top:14px;align-items:center;gap:6px;font-weight:700;font-size:14px;color:#fff;background:linear-gradient(140deg,var(--brand),var(--brand2));border-radius:999px;padding:11px 21px;border:none;cursor:pointer;box-shadow:0 8px 20px rgba(47,85,232,.28);}
.spin{width:15px;height:15px;border:2px solid rgba(255,255,255,.45);border-top-color:#fff;border-radius:50%;animation:spin .8s linear infinite;}
.mok{color:var(--green);font-weight:800;}
.mfail{color:var(--pos);font-weight:800;}

/* ---- 双分数 + 拥挤度 + 情景模拟器 ---- */
.dual-score{display:flex;align-items:center;justify-content:center;gap:8px;margin:8px 0 4px;padding:13px 12px;background:var(--panel2);border:1px solid var(--line);border-radius:15px;cursor:help;}
.ds-item{text-align:center;flex:1;min-width:0;}
.ds-k{font-size:11.5px;color:var(--ink3);font-weight:700;letter-spacing:.02em;}
.ds-v{font-family:var(--mono);font-size:31px;font-weight:800;line-height:1.15;}
.ds-s{font-size:11px;color:var(--ink3);}
.ds-op{flex:none;display:flex;flex-direction:column;align-items:center;color:var(--ink3);font-weight:800;min-width:40px;}
.ds-minus{font-family:var(--mono);font-size:17px;color:var(--pos);}
.ds-op-l{font-size:10px;letter-spacing:.05em;}
.ds-eq{font-size:19px;color:var(--ink3);}
@media(max-width:520px){.ds-v{font-size:23px;}.ds-op{min-width:30px;}}

.block-note{margin:0 0 13px;font-size:13.6px;color:var(--ink2);line-height:1.8;}
.crowd-box{border:1px solid var(--line);border-radius:14px;padding:14px 16px;background:var(--panel2);}
.crowd-box.ok{border-color:rgba(21,160,94,.3);background:var(--greenS);}
.crowd-h{font-size:13px;font-weight:800;color:var(--ink2);margin-bottom:9px;}
.crowd-box.ok .crowd-h{color:var(--green);}
.crowd-tags{display:flex;flex-wrap:wrap;gap:8px;}
.crowd-tag{font-size:12.3px;font-weight:700;color:var(--pos);background:var(--posS);border:1px solid rgba(208,52,46,.2);border-radius:999px;padding:3.5px 11px;}
.crowd-tag.ok{color:var(--green);background:#fff;border-color:rgba(21,160,94,.3);}
.pen-note{font-family:var(--mono);font-size:11.5px;color:var(--pos);font-weight:800;}

.sim-wrap{display:grid;grid-template-columns:340px 1fr;gap:18px;align-items:start;}
@media(max-width:860px){.sim-wrap{grid-template-columns:1fr;}}
.sim-sliders{background:var(--panel);border:1px solid var(--line);border-radius:17px;padding:19px 19px 16px;box-shadow:var(--shadow-sm);}
.sim-ctl{margin-bottom:17px;}
.sc-top{display:flex;align-items:baseline;justify-content:space-between;margin-bottom:7px;gap:10px;}
.sc-l{font-size:13.3px;font-weight:700;color:var(--ink2);}
.sc-v{font-weight:800;font-size:15px;color:var(--brand);white-space:nowrap;}
.sc-range{width:100%;-webkit-appearance:none;appearance:none;height:6px;border-radius:999px;background:linear-gradient(90deg,var(--brandS),#D5DDF6);outline:none;}
.sc-range::-webkit-slider-thumb{-webkit-appearance:none;appearance:none;width:20px;height:20px;border-radius:50%;background:#fff;border:3px solid var(--brand);box-shadow:0 2px 7px rgba(47,85,232,.35);cursor:pointer;}
.sc-range::-moz-range-thumb{width:18px;height:18px;border-radius:50%;background:#fff;border:3px solid var(--brand);cursor:pointer;}
.sim-tip{font-size:12px;color:var(--ink3);line-height:1.7;margin-top:4px;padding-top:12px;border-top:1px dashed var(--line);}
.sim-out{background:var(--panel);border:1px solid var(--line);border-radius:17px;padding:19px;box-shadow:var(--shadow-sm);}
.sim-kpis{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;}
@media(max-width:640px){.sim-kpis{grid-template-columns:repeat(2,1fr);}}
.sim-kpi{background:linear-gradient(180deg,#FFFFFF,var(--panel2));border:1px solid var(--line);border-radius:14px;padding:14px 15px;}
.sim-kpi .k{font-size:11.8px;color:var(--ink3);font-weight:700;}
.sim-kpi .v{font-family:var(--mono);font-size:24px;font-weight:800;line-height:1.3;margin:3px 0 2px;}
.sim-kpi .v small{font-size:12px;font-weight:700;}
.sim-kpi .s{font-size:11.3px;color:var(--ink3);line-height:1.55;}
.sim-kpi.lamp .v{font-family:var(--sans);font-size:16px;padding-top:2px;}

.list-actions{display:flex;align-items:center;gap:14px;}
.btn-csv{flex:none;border:1px solid var(--brand);background:var(--brandS);color:var(--brandD);font-weight:800;font-size:13px;border-radius:999px;padding:8px 18px;cursor:pointer;transition:.15s;white-space:nowrap;font-family:var(--sans);}
.btn-csv:hover{background:var(--brand);color:#fff;box-shadow:0 6px 16px rgba(47,85,232,.28);transform:translateY(-1px);}

/* ==== 历史数据面板 ==== */
.sec-note b{color:var(--ink);}
.hc-cards{display:grid;grid-template-columns:repeat(6,1fr);gap:12px;margin:2px 0 18px;}
@media(max-width:900px){.hc-cards{grid-template-columns:repeat(3,1fr);}}
@media(max-width:520px){.hc-cards{grid-template-columns:repeat(2,1fr);}}
.hc{background:linear-gradient(180deg,#FFFFFF,var(--panel2));border:1px solid var(--line);border-radius:15px;padding:14px 15px;box-shadow:var(--shadow-sm);}
.hc-k{font-size:11.8px;color:var(--ink3);font-weight:700;white-space:nowrap;}
.hc-v{font-family:var(--mono);font-size:20px;font-weight:800;margin-top:4px;color:var(--ink);line-height:1.35;}

.hd-chips{display:flex;flex-wrap:wrap;gap:9px;margin-bottom:14px;}
.hd-chip{font-family:var(--sans);font-size:13.3px;font-weight:700;color:var(--ink2);background:var(--panel);
  border:1px solid var(--line);border-radius:999px;padding:8px 17px;cursor:pointer;transition:.15s cubic-bezier(.4,0,.2,1);white-space:nowrap;}
.hd-chip:hover{border-color:var(--brand);color:var(--brandD);background:var(--brandS);transform:translateY(-1px);}
.hd-chip.on{background:linear-gradient(140deg,var(--brand),var(--brand2));color:#fff;border-color:transparent;box-shadow:0 7px 18px rgba(47,85,232,.26);}

.hd-panel{background:var(--panel);border:1px solid var(--line);border-radius:20px;padding:19px 21px;box-shadow:var(--shadow-sm);margin-bottom:18px;}
.hd-panel-h{font-size:15px;font-weight:800;color:var(--ink);margin-bottom:12px;padding-bottom:11px;border-bottom:1px solid var(--line2);}
.h-cap{font-size:12.6px;font-weight:800;color:var(--ink3);letter-spacing:.04em;margin:14px 0 8px;}
.h-cap:first-child{margin-top:0;}
.h-empty{font-size:13px;color:var(--ink3);background:var(--panel2);border:1px dashed var(--line);border-radius:12px;padding:16px;text-align:center;}

.hbar-list{display:flex;flex-direction:column;gap:9px;}
.hbar-row{display:grid;grid-template-columns:150px 1fr 190px;gap:12px;align-items:center;}
@media(max-width:720px){.hbar-row{grid-template-columns:110px 1fr;}.hbar-val{grid-column:1/-1;text-align:right;}}
.hbar-lab{font-size:13px;font-weight:700;color:var(--ink);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;}
.hbar-n{font-style:normal;font-family:var(--mono);font-size:11px;color:var(--ink3);font-weight:700;margin-left:6px;}
.hbar-track{height:9px;border-radius:999px;background:var(--line2);overflow:hidden;}
.hbar-fill{display:block;height:100%;border-radius:999px;transition:width .4s cubic-bezier(.4,0,.2,1);}
.hbar-val{font-family:var(--mono);font-size:12.4px;font-weight:800;text-align:right;white-space:nowrap;}

table.ht{width:100%;border-collapse:collapse;font-size:13px;}
table.ht thead th{text-align:left;font-size:11.8px;font-weight:800;color:var(--ink3);padding:8px 10px;border-bottom:1.5px solid var(--line);white-space:nowrap;}
table.ht td{padding:8px 10px;border-bottom:1px solid var(--line2);color:var(--ink);}
table.ht tbody tr:hover{background:var(--panel2);}
table.ht .num{font-family:var(--mono);font-weight:700;text-align:right;white-space:nowrap;}
table.ht thead th:nth-child(n+2){text-align:right;}

.h-mine{background:linear-gradient(135deg,var(--brandS),var(--brandS2));border:1px solid rgba(47,85,232,.16);border-radius:15px;padding:15px 17px;margin-bottom:12px;}
.h-mine-h{font-size:13.6px;font-weight:800;color:var(--brandD);}
.h-mine-s{font-size:13px;color:var(--ink2);margin:6px 0 10px;}
.h-mine-s b{font-family:var(--mono);color:var(--ink);}
.h-mine-thin{margin-left:8px;font-size:11.5px;font-weight:700;color:var(--gold);background:var(--goldS);border-radius:6px;padding:1px 7px;}
.h-mine-list{display:flex;flex-wrap:wrap;gap:7px;}
.h-chip{display:inline-flex;align-items:center;gap:6px;font-size:11.8px;font-weight:700;color:var(--ink);
  background:#fff;border:1px solid var(--line);border-radius:8px;padding:3px 10px;}
.h-chip em{font-style:normal;font-family:var(--mono);font-weight:800;}

/* ---- 顶部：2026 全年总览入口 ---- */
.tabs-row{display:flex;align-items:flex-start;gap:14px;}
.tabs-row .stock-tabs{flex:1 1 auto;min-width:0;}
.tabs-row .year-entry{margin-top:20px;}
.year-entry{flex:none;display:inline-flex;align-items:center;gap:7px;font-family:var(--sans);font-size:13.6px;font-weight:800;
  color:#fff;background:linear-gradient(140deg,var(--brand),var(--teal));border:none;border-radius:999px;
  padding:11px 18px;cursor:pointer;white-space:nowrap;box-shadow:0 8px 20px rgba(15,163,180,.28);transition:.18s cubic-bezier(.4,0,.2,1);}
.year-entry:hover{transform:translateY(-1.5px);box-shadow:0 12px 26px rgba(15,163,180,.36);}
.year-entry:active{transform:translateY(0);}
.year-entry .ye-ic{font-size:14px;line-height:1;}
@media(max-width:720px){.tabs-row{flex-wrap:wrap;gap:8px;}.tabs-row .stock-tabs{flex-basis:100%;order:2;}.year-entry{order:1;}}

/* ---- 2026 全年总览 ---- */
.year-wrap{margin:2px 0 20px;scroll-margin-top:80px;border:1px solid #DCE6FB;border-radius:18px;
  background:linear-gradient(180deg,#FBFDFF,#F2F7FF 40%,#EEF6F8);padding:19px;box-shadow:var(--shadow-sm);}
.year-head{display:flex;align-items:baseline;justify-content:space-between;gap:12px;flex-wrap:wrap;margin-bottom:14px;}
.year-head h3{margin:0;font-size:17px;font-weight:900;color:var(--ink);letter-spacing:.01em;}
.year-head h3 .yr{background:linear-gradient(96deg,var(--brandD),var(--brand2) 60%,var(--teal));-webkit-background-clip:text;background-clip:text;-webkit-text-fill-color:transparent;}
.year-sub{font-size:12.5px;color:var(--ink3);font-weight:700;}
.year-kpis{display:grid;grid-template-columns:repeat(6,1fr);gap:10px;margin-bottom:16px;}
@media(max-width:920px){.year-kpis{grid-template-columns:repeat(3,1fr);}}
@media(max-width:520px){.year-kpis{grid-template-columns:repeat(2,1fr);}}
.yk{background:#fff;border:1px solid var(--line);border-radius:13px;padding:12px 13px;box-shadow:var(--shadow-sm);}
.yk-k{font-size:11.5px;color:var(--ink3);font-weight:700;white-space:nowrap;}
.yk-v{font-family:var(--mono);font-size:19px;font-weight:800;margin-top:3px;color:var(--ink);line-height:1.35;}
.year-grid{display:grid;grid-template-columns:repeat(6,1fr);gap:10px;}
@media(max-width:1020px){.year-grid{grid-template-columns:repeat(4,1fr);}}
@media(max-width:680px){.year-grid{grid-template-columns:repeat(2,1fr);}}
.ycard{position:relative;background:#fff;border:1px solid var(--line);border-radius:14px;
  padding:12px 13px 11px 16px;overflow:hidden;transition:.18s cubic-bezier(.4,0,.2,1);min-width:0;}
.ycard::before{content:'';position:absolute;left:0;top:0;bottom:0;width:4px;background:var(--ink3);}
.ycard.up::before{background:linear-gradient(180deg,var(--green),rgba(21,160,94,.3));}
.ycard.down::before{background:linear-gradient(180deg,var(--pos),rgba(208,52,46,.3));}
.ycard:hover{transform:translateY(-3px);box-shadow:0 12px 26px rgba(20,30,60,.1);}
.ycard-m{font-family:var(--mono);font-size:12.5px;font-weight:800;color:var(--ink2);display:flex;justify-content:space-between;align-items:center;gap:6px;}
.ycard-n{font-size:10.5px;color:var(--ink3);font-weight:700;background:var(--panel2);border-radius:999px;padding:1px 7px;flex:none;}
.ycard-avg{font-family:var(--mono);font-size:21px;font-weight:900;margin:5px 0 3px;letter-spacing:-.01em;}
.ycard-sub{font-size:11.5px;color:var(--ink2);line-height:1.72;}
.ycard-w{font-size:11px;color:var(--ink3);line-height:1.62;margin-top:5px;border-top:1px dashed var(--line);padding-top:5px;}
.ycard-w b{font-family:var(--mono);}
.year-bars{margin-top:16px;}
.year-cap{font-size:12px;color:var(--ink3);font-weight:700;margin-bottom:8px;}
.year-note{font-size:11.5px;color:var(--ink3);margin-top:12px;line-height:1.7;}
#yearOverview.flash{animation:yflash .95s ease;}
@keyframes yflash{0%{box-shadow:0 0 0 0 rgba(47,85,232,.4);}100%{box-shadow:0 0 0 16px rgba(47,85,232,0);}}

.hist-cols{display:grid;grid-template-columns:1fr 1fr;gap:16px;}
@media(max-width:860px){.hist-cols{grid-template-columns:1fr;}}
.hist-col{background:var(--panel);border:1px solid var(--line);border-radius:17px;padding:17px 19px;box-shadow:var(--shadow-sm);}
.hist-col h3{font-size:14px;font-weight:800;margin:0 0 11px;color:var(--ink);}
.hist-note{font-size:11.8px;color:var(--ink3);line-height:1.75;margin-top:14px;padding-top:12px;border-top:1px dashed var(--line);}

details.dh{margin-top:9px;border:1px dashed var(--line);border-radius:12px;background:var(--panel2);}
details.dh>summary{cursor:pointer;font-size:12.4px;font-weight:800;color:var(--brandD);padding:8px 13px;list-style:none;display:flex;align-items:center;gap:7px;}
details.dh>summary::-webkit-details-marker{display:none;}
details.dh>summary::before{content:'▸';font-size:11px;transition:.15s;}
details.dh[open]>summary::before{transform:rotate(90deg);}
details.dh>summary:hover{color:var(--brand);}
.dh-b{padding:4px 13px 14px;}
.dh-b .hbar-row{grid-template-columns:120px 1fr 150px;}
.dh-b table.ht{font-size:12.2px;}

/* ---- 做盘 / 炒作信号 ---- */
.sig-empty{margin:0 16px 16px;padding:15px 17px;border-radius:13px;background:var(--greenS);color:#137a49;font-size:14px;line-height:1.7;}
.sig-box{margin:0 16px 16px;}
.sig-head{display:flex;align-items:center;gap:10px;margin:2px 0 12px;}
.sig-flag{font-size:13px;font-weight:700;padding:3px 12px;border-radius:999px;white-space:nowrap;}
.sig-flag.sig-high{background:var(--posS);color:#C0392B;}
.sig-flag.sig-mid{background:var(--goldS);color:#B7791F;}
.sig-flag.sig-low{background:var(--brandS);color:#5A6B80;}
.sig-count{font-size:12.5px;color:var(--ink3);}
.sig-item{border:1px solid var(--line);border-left-width:3px;border-radius:13px;padding:13px 15px;margin-bottom:10px;background:var(--panel2);}
.sig-item.sig-high{border-left-color:var(--pos);}
.sig-item.sig-mid{border-left-color:var(--gold);}
.sig-item.sig-low{border-left-color:#8FA6C0;}
.si-top{display:flex;justify-content:space-between;align-items:center;margin-bottom:5px;}
.si-tag{font-size:12px;font-weight:700;color:var(--ink2);background:var(--bg2);padding:2px 9px;border-radius:6px;}
.si-lv{font-size:12px;font-weight:700;color:var(--ink3);}
.sig-item.sig-high .si-lv{color:var(--pos);}
.sig-item.sig-mid .si-lv{color:var(--gold);}
.si-txt{font-size:13.5px;color:var(--ink2);line-height:1.62;}
.si-src{display:inline-block;margin-top:7px;font-size:12.5px;color:var(--brand);text-decoration:none;}
.si-src:hover{text-decoration:underline;}

.dsc-box{margin:0 16px 16px;padding:14px 16px;border-radius:13px;background:linear-gradient(135deg,var(--brandS),var(--brandS2));border:1px solid #DCE7F6;}
.dsc-h{font-weight:800;font-size:14px;color:var(--brandD);margin-bottom:6px;}
.dsc-h .en{font-size:10px;letter-spacing:.14em;color:var(--ink3);font-weight:700;margin-left:6px;}
.dsc-note{display:block;font-size:12.5px;color:var(--ink2);line-height:1.65;margin-bottom:9px;}
.dsc-links{display:flex;flex-wrap:wrap;gap:8px;}
.dsc-link{display:inline-flex;flex-direction:column;gap:1px;padding:8px 14px;border-radius:11px;background:var(--panel);border:1px solid #D7E3F2;color:var(--brand2);text-decoration:none;font-size:13px;font-weight:700;line-height:1.25;transition:.16s;box-shadow:var(--shadow-sm);}
.dsc-link:hover{background:#EAF3FD;border-color:#9DC7EC;transform:translateY(-1px);color:var(--brandD);}
.dsc-link small{font-weight:500;color:var(--ink3);font-size:11px;}
/* —— 公开讨论 Top5 —— */
.dsc-top-h,.pb-h,.dsc-more-h{font-size:12.5px;font-weight:800;color:var(--brandD);margin:12px 0 7px;display:flex;align-items:baseline;gap:8px;flex-wrap:wrap;}
.dsc-top-h span,.pb-h span{font-weight:500;font-size:11px;color:var(--ink3);}
.dsc-more-h{margin-top:13px;padding-top:11px;border-top:1px dashed #C9D9EE;color:var(--ink2);}
ol.dsc-top{list-style:none;margin:0;padding:0;display:flex;flex-direction:column;gap:7px;}
.dt-link{display:block;text-decoration:none;color:inherit;background:var(--panel);border:1px solid #DCE7F6;border-radius:11px;padding:9px 11px;transition:.16s;}
.dt-link:hover{border-color:#9DC7EC;box-shadow:var(--shadow-sm);transform:translateY(-1px);}
ol.dsc-top>li{background:var(--panel);border:1px solid #DCE7F6;border-radius:11px;padding:9px 11px;}
.dt-row{display:flex;align-items:flex-start;gap:8px;}
.dt-ch{flex:0 0 auto;font-size:10.5px;font-weight:800;padding:1px 7px;border-radius:6px;border:1px solid;line-height:1.6;margin-top:1px;}
.dt-title{font-size:13px;font-weight:700;color:var(--ink1);line-height:1.5;}
.dt-link:hover .dt-title{color:var(--brandD);}
.dt-intro{font-size:11.5px;color:var(--ink3);line-height:1.55;margin:4px 0 0 0;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;}
.dt-meta{display:flex;justify-content:space-between;gap:10px;margin-top:5px;font-size:10.5px;color:var(--ink3);}
.dt-date{flex:0 0 auto;}
/* —— 套路拆解折叠卡 —— */
.pb-list{display:flex;flex-direction:column;gap:7px;}
.pb-item{background:var(--panel);border:1px solid #DCE7F6;border-left:3px solid var(--brand2);border-radius:10px;overflow:hidden;}
.pb-item.pb-warn{border-left-color:#e06a3b;background:#FFF8F4;}
.pb-item.pb-note{border-left-color:#e0a53b;background:#FFFCF3;}
.pb-item.pb-good{border-left-color:#2faa6a;background:#F4FCF8;}
.pb-item summary{list-style:none;cursor:pointer;padding:9px 11px;display:flex;align-items:center;gap:8px;flex-wrap:wrap;}
.pb-item summary::-webkit-details-marker{display:none;}
.pb-tag{flex:0 0 auto;font-size:10.5px;font-weight:800;color:#fff;background:var(--brand2);border-radius:6px;padding:1px 8px;line-height:1.7;}
.pb-warn .pb-tag{background:#e06a3b;} .pb-note .pb-tag{background:#e0a53b;} .pb-good .pb-tag{background:#2faa6a;}
.pb-title{flex:1 1 auto;font-size:12.5px;font-weight:700;color:var(--ink1);line-height:1.5;min-width:0;}
.pb-badge{flex:0 0 auto;font-size:10px;font-weight:800;border:1px solid currentColor;border-radius:6px;padding:0 7px;line-height:1.7;color:var(--brand2);}
.pb-warn .pb-badge{color:#d45a2c;} .pb-note .pb-badge{color:#cf951f;} .pb-good .pb-badge{color:#239056;}
.pb-item[open] .pb-badge{display:none;}
.pb-body{padding:0 11px 10px 11px;font-size:12px;line-height:1.65;color:var(--ink2);}
.pb-why{margin-bottom:5px;} .pb-guard{color:var(--ink1);}
.pb-body b{color:var(--brandD);}
@media(max-width:600px){.dsc-link{padding:7px 11px;}.dt-title{font-size:12.5px;}}

/* ---- 滚动条 / 焦点 / 动效 ---- */
::-webkit-scrollbar{width:11px;height:11px;}
::-webkit-scrollbar-track{background:transparent;}
::-webkit-scrollbar-thumb{background:#C9D4E6;border-radius:8px;border:3px solid transparent;background-clip:content-box;}
::-webkit-scrollbar-thumb:hover{background:#A9BAD2;background-clip:content-box;border:3px solid transparent;}
:focus-visible{outline:2px solid var(--brand2);outline-offset:2px;border-radius:8px;}
table tbody tr{transition:background .14s ease;}
table.lot thead th{position:sticky;top:0;z-index:2;}
.web-title,.hero-h,.page-h,.sec-h{background:linear-gradient(96deg,var(--brandD),var(--brand2) 62%,var(--teal));-webkit-background-clip:text;background-clip:text;-webkit-text-fill-color:transparent;}
.hkpi,.stock-tab,.btn-refresh{will-change:transform;}
.pill,.tag,.chip{transition:background .14s ease,color .14s ease;}
a{transition:color .14s ease;}
@media print{.topbar,.btn-refresh,.stock-tabs,.modal-mask{display:none!important}body{background:#fff}}

.hist-all{margin-top:14px;border:1px solid var(--line);border-radius:13px;background:#fff;}
.hist-all>summary{cursor:pointer;padding:12px 16px;font-weight:700;color:var(--ink);list-style:none;}
.hist-all>summary::-webkit-details-marker{display:none;}
.hist-all>summary::before{content:'▸ ';color:var(--brand);}
.hist-all[open]>summary::before{content:'▾ ';}
.hist-all .ht{margin:0 12px 12px;}
.hist-all .ht tbody{max-height:none;}
.hist-all table.ht thead th{position:sticky;top:0;z-index:3;background:var(--panel);box-shadow:inset 0 -1.5px 0 var(--line);}
.hist-all table.ht tbody tr:nth-child(even){background:rgba(248,250,254,.66);}
.hist-all table.ht tbody tr:hover{background:var(--brandS);}
details.hist-all[open] > table{animation:fadeUp .22s ease;}
@keyframes fadeUp{from{opacity:0;transform:translateY(-3px);}to{opacity:1;transform:none;}}
table.ht td.num,table.ht th.num{font-variant-numeric:tabular-nums;}
@media(prefers-reduced-motion:reduce){
  *{animation-duration:.001ms !important;animation-iteration-count:1 !important;transition-duration:.001ms !important;}
  html{scroll-behavior:auto;}
}

/* ---- 保荐人层级 ---- */
.tier-def{border-top:none;padding-top:0;margin-top:0;font-size:13.6px;color:var(--ink2);line-height:1.8;}
.tier-def>b{color:var(--ink);}
.tier-tabs{display:flex;gap:10px;margin:14px 0 0;flex-wrap:wrap;}
.tier-tab{font-family:var(--sans);font-size:13.6px;font-weight:800;color:var(--ink2);background:var(--panel);
  border:1px solid var(--line);border-radius:999px;padding:10px 21px;cursor:pointer;transition:.16s cubic-bezier(.4,0,.2,1);
  display:inline-flex;align-items:center;gap:6px;}
.tier-tab em{font-style:normal;font-size:12px;font-weight:700;color:var(--ink3);}
.tier-tab:hover{border-color:var(--brand);color:var(--brandD);background:var(--brandS);transform:translateY(-1px);}
.tier-tab.on{background:linear-gradient(140deg,var(--brand),var(--brand2));color:#fff;border-color:transparent;box-shadow:0 8px 18px rgba(47,85,232,.26);}
.tier-tab.on em{color:rgba(255,255,255,.85);}
.tier-panel{margin-top:12px;border:1px solid var(--line);border-radius:15px;background:var(--panel2);padding:15px 17px;}
.tp-hd{display:flex;align-items:center;gap:10px;flex-wrap:wrap;font-size:15px;color:var(--ink);}
.tp-hd>b{font-size:16px;}
.tp-add{font-size:12px;font-weight:800;color:#fff;background:linear-gradient(140deg,var(--brand),var(--brand2));border-radius:999px;padding:2px 10px;}
.tp-sub{margin-left:auto;font-size:12.6px;color:var(--ink3);}
.tp-kw{margin-top:10px;display:flex;flex-wrap:wrap;gap:6px;align-items:center;}
.tp-kw-l{font-size:12.4px;color:var(--ink3);font-weight:700;margin-right:2px;}
.tp-chip{font-size:12.4px;font-weight:600;color:var(--ink2);background:var(--panel);border:1px solid var(--line);border-radius:7px;padding:2px 10px;}
.tp-tab{margin-top:12px;}
.tp-note{margin-top:10px;font-size:11.8px;color:var(--ink3);line-height:1.7;}

/* ---- 窄屏自适应 ---- */
.hist-cols>*,.hist-col,.tier-panel,.hd-panel{min-width:0;}
.hist-col,.tier-panel,.hd-panel{overflow-x:auto;}
@media(max-width:760px){
  table.ht thead th{white-space:normal;}
  table.ht{font-size:12px;}
  table.ht thead th,table.ht td{padding-left:7px;padding-right:7px;}
  .hist-col{padding:14px 13px;}
  .hist-all .ht{margin:0 8px 8px;}
}

/* ---- 打新日历 · 关键节点 ---- */
.cal{margin:14px 0 8px;border:1px solid var(--line);border-radius:17px;background:linear-gradient(180deg,#FFFFFF,#F8FAFE);box-shadow:var(--shadow-sm);overflow:hidden;}
.cal-h{display:flex;align-items:baseline;justify-content:space-between;gap:12px;padding:13px 19px;border-bottom:1px solid var(--line2);background:linear-gradient(90deg,var(--brandS),rgba(255,255,255,0));}
.cal-h>span:first-child{font-weight:800;font-size:14.5px;color:var(--ink);}
.cal-sub{font-size:11.5px;color:var(--ink3);letter-spacing:.03em;text-align:right;}
.cal-row{display:grid;grid-template-columns:126px 1fr 92px;align-items:center;gap:14px;padding:11px 19px;border-top:1px solid var(--line2);}
.cal-row:first-of-type{border-top:none;}
.cal-id{display:flex;flex-direction:column;line-height:1.35;min-width:0;}
.cal-code{font-family:var(--mono);font-size:11px;color:var(--ink3);}
.cal-name{font-weight:700;font-size:13.5px;color:var(--ink);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.cal-track{display:flex;flex-wrap:wrap;gap:6px;min-width:0;}
.cal-node{display:inline-flex;align-items:center;gap:5px;font-size:11.5px;color:var(--ink2);padding:3px 11px;border-radius:999px;background:var(--panel2);border:1px solid var(--line);white-space:nowrap;}
.cal-node em{font-style:normal;font-family:var(--mono);font-size:11px;color:var(--ink3);}
.cal-node.done{opacity:.5;}
.cal-node.now{background:var(--brandS);border-color:#C7D6FF;color:var(--brandD);font-weight:800;}
.cal-node.now em{color:var(--brandD);}
.cal-st{text-align:right;font-size:12px;font-weight:800;color:var(--ink3);}
.cal-st.hot{color:var(--brand);}
.cal-st.soon{color:var(--gold);}
.cal-st.done{color:var(--ink3);font-weight:600;}
@media(max-width:760px){
  .cal-row{grid-template-columns:1fr;gap:7px;padding:12px 16px;}
  .cal-st{text-align:left;}
}

/* ---- 新股暗盘 · 二套对照（辉立 / 富途） ---- */
.gm-wrap{margin:16px 0 8px;border:1px solid var(--line);border-radius:17px;background:var(--panel);box-shadow:var(--shadow-sm);overflow:hidden;}
.gm-h{display:flex;align-items:baseline;justify-content:space-between;gap:12px;flex-wrap:wrap;padding:14px 21px;border-bottom:1px solid var(--line2);background:linear-gradient(90deg,var(--brandS),rgba(255,255,255,0));}
.gm-h h3{margin:0;font-size:16px;font-weight:900;color:var(--ink);}
.gm-h h3 .gm2{background:linear-gradient(96deg,var(--brandD),var(--brand2) 60%,var(--teal));-webkit-background-clip:text;background-clip:text;-webkit-text-fill-color:transparent;}
.gm-h .gm-s{font-size:11.5px;color:var(--ink3);font-weight:700;letter-spacing:.02em;}
.gm-note{padding:12px 21px 0;margin:0;font-size:13px;color:var(--ink2);line-height:1.72;}
.gm-note b{color:var(--ink);}
.gm-cols{display:grid;grid-template-columns:1fr 1fr;gap:14px;padding:15px 21px 4px;}
@media(max-width:760px){.gm-cols{grid-template-columns:1fr;}}
.gm-col{border:1px solid var(--line);border-radius:15px;padding:14px 16px;}
.gm-col.ph{border-color:#DAE3FB;background:linear-gradient(160deg,#F2F6FF,#FBFDFF);}
.gm-col.ft{border-color:#F2E3C8;background:linear-gradient(160deg,#FFF8EC,#FFFDFA);}
.gm-ch{display:flex;align-items:center;gap:10px;margin-bottom:8px;}
.gm-badge{width:32px;height:32px;border-radius:10px;display:grid;place-items:center;font-weight:800;font-size:15px;color:#fff;flex:none;box-shadow:0 6px 14px rgba(20,30,60,.14);}
.gm-col.ph .gm-badge{background:linear-gradient(140deg,var(--brand),var(--brand2));}
.gm-col.ft .gm-badge{background:linear-gradient(140deg,#D88A0F,#F0A93C);}
.gm-cn{font-weight:800;font-size:15px;color:var(--ink);line-height:1.3;}
.gm-cv{font-size:11.5px;color:var(--ink3);font-weight:700;}
.gm-tag{margin-left:auto;font-size:10.5px;font-weight:800;border-radius:999px;padding:3px 10px;white-space:nowrap;}
.gm-col.ph .gm-tag{color:var(--brandD);background:#E4ECFF;}
.gm-col.ft .gm-tag{color:#9A6206;background:#FBEBCE;}
.gm-share{font-size:13px;font-weight:800;color:var(--ink);margin-bottom:5px;}
.gm-desc{font-size:12.3px;color:var(--ink2);line-height:1.68;margin-bottom:9px;}
.gm-brk{font-size:12px;color:var(--ink2);line-height:1.72;}
.gm-brk b{color:var(--ink);font-weight:800;}
.gm-link{display:inline-flex;align-items:center;gap:5px;margin-top:10px;font-size:12.3px;font-weight:800;color:var(--brand);text-decoration:none;}
.gm-col.ft .gm-link{color:#B97409;}
.gm-link:hover{text-decoration:underline;}
.gm-tbl{padding:6px 21px 2px;}
.gm-tbl-h{display:flex;align-items:baseline;justify-content:space-between;gap:12px;flex-wrap:wrap;font-size:12.5px;font-weight:800;color:var(--ink2);margin:8px 0 8px;}
.gm-tbl-n{font-size:11.5px;font-weight:700;color:var(--ink3);}
.gm-scroll{max-height:648px;overflow-y:auto;overflow-x:auto;-webkit-overflow-scrolling:touch;
  border:1px solid var(--line2);border-radius:12px;margin-bottom:4px;
  scrollbar-width:thin;scrollbar-color:#C3CCE0 transparent;}
.gm-scroll::-webkit-scrollbar{width:9px;height:9px;}
.gm-scroll::-webkit-scrollbar-thumb{background:#C3CCE0;border-radius:99px;border:2px solid #fff;background-clip:content-box;}
.gm-scroll::-webkit-scrollbar-thumb:hover{background:#A9B5D2;background-clip:content-box;}
.gm-scroll::-webkit-scrollbar-track{background:transparent;}
table.gm-tab{width:100%;border-collapse:collapse;min-width:640px;font-size:12.5px;}
.gm-tab thead th{position:sticky;top:0;z-index:2;background:#F4F7FE;box-shadow:inset 0 -1px 0 var(--line);}
.gm-tab th{text-align:left;font-weight:800;color:var(--ink3);font-size:11px;padding:9px 11px;border-bottom:1px solid var(--line);white-space:nowrap;}
.gm-tab th.num{text-align:right;}
.gm-tab td{padding:8px 11px;border-bottom:1px solid var(--line2);vertical-align:middle;}
.gm-tab tbody tr:hover td{background:#F7FAFF;}
.gm-tab tbody tr:last-child td{border-bottom:none;}
.gi-row.is-wait{background:linear-gradient(90deg,rgba(216,138,15,.045),transparent 40%);}
.gi-co{display:flex;align-items:center;gap:7px;min-width:0;}
.gi-dot{width:7px;height:7px;border-radius:50%;flex:none;}
.gi-dot.done{background:#B6BFCF;}
.gi-dot.soon{background:var(--gold);box-shadow:0 0 0 3px var(--goldS);}
.gi-dot.now{background:var(--green);box-shadow:0 0 0 3px var(--greenS);}
.gi-meta{display:flex;align-items:center;gap:8px;margin-top:2px;padding-left:14px;}
.gi-ind{font-size:11px;color:var(--ink3);font-weight:600;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;max-width:230px;}
.gi-num{text-align:right;}
.gi-main{font-weight:800;color:var(--ink);white-space:nowrap;}
.gi-dt{color:var(--brandD);}
.gi-sub{font-size:10.5px;color:var(--ink3);font-weight:600;margin-top:1px;white-space:nowrap;}
.gi-ft{display:flex;align-items:center;gap:6px;}
.gi-row .nm{font-weight:800;color:var(--ink);font-size:13px;}
.gi-row .cd{font-family:var(--mono);font-size:11px;color:var(--ink3);}
.gm-note-btn{flex:none;font-family:var(--sans);font-size:11px;font-weight:800;color:var(--brandD);background:var(--brandS);
  border:1px solid #D4E0FF;border-radius:7px;padding:2px 8px;cursor:pointer;transition:.15s;white-space:nowrap;}
.gm-note-btn:hover{background:#E2EBFF;}
.gm-note-btn.on{color:#fff;background:var(--brand);border-color:var(--brand);}
.gm-tab .wait{color:var(--ink3);font-size:12px;font-weight:600;}
.gm-tab .dt{font-weight:800;color:var(--brandD);}
.gm-ctd{display:inline-block;font-size:10.5px;font-weight:800;border-radius:999px;padding:2px 7px;margin-left:6px;}
.gm-ctd.soon{color:#B97409;background:var(--goldS);}
.gm-ctd.now{color:#137a49;background:var(--greenS);}
.gm-ctd.done{color:var(--ink3);background:#EEF1F6;}
.gm-st{display:inline-block;font-size:10.5px;font-weight:800;border-radius:999px;padding:2px 8px;white-space:nowrap;}
.gm-st.soon{color:#B97409;background:var(--goldS);}
.gm-st.now{color:#fff;background:#E8890C;}
.gm-st.done{color:var(--ink3);background:#EEF1F6;}
.gm-px{font-weight:800;font-family:var(--mono);}
.gm-px.up{color:var(--pos);}
.gm-px.down{color:var(--green);}
.gm-px.flat{color:var(--ink2);}
.gm-chg{font-size:11px;font-weight:700;font-family:var(--mono);margin-left:5px;white-space:nowrap;}
.gm-chg.up{color:var(--pos);}
.gm-chg.down{color:var(--green);}
.gm-chg.flat{color:var(--ink3);}
.gm-note-row td{background:#FAFBFE!important;font-size:11.5px;color:var(--ink2);line-height:1.7;padding:10px 14px 12px 30px;}
.gm-note-row .gm-noteb{color:var(--brandD);font-weight:800;margin-bottom:2px;}
.gm-noteb{color:var(--brandD);font-weight:800;margin-right:6px;}
tr.listed,tr.listed td{color:var(--ink3);background:#FAFBFE;}
tr.listed:hover td{background:#F3F5FA;}
.stock-tab.listed{opacity:.55;}
.st-done{background:#D7DDE8!important;color:#6B7484!important;}
.st-listed{background:#EEF1F6;color:var(--ink3);}
@media(max-width:760px){
  .gm-scroll{max-height:none;overflow-x:hidden;border:none;border-radius:0;}
  table.gm-tab{min-width:0;}
  .gm-tab thead{display:none;}
  .gm-tab tbody{display:block;}
  .gm-tab tr.gi-row{display:grid;grid-template-columns:1fr auto;gap:2px 10px;
    padding:13px 4px;border-bottom:1px solid var(--line2);align-items:start;}
  .gm-tab tr.gi-row:hover td{background:none;}
  .gm-tab td{display:block;border-bottom:none!important;padding:2px 0;white-space:normal;}
  .gi-row td:nth-child(1){grid-column:1;}
  .gi-row td:nth-child(2){grid-column:2;text-align:right;}
  .gi-row td:nth-child(3){grid-column:1;}
  .gi-row td:nth-child(4){grid-column:2;text-align:right;}
  .gi-row td:nth-child(5){grid-column:1;}
  .gi-row td:nth-child(6){grid-column:2;text-align:right;display:flex;flex-direction:column;align-items:flex-end;gap:3px;}
  .gi-num,.gi-row td:nth-child(4){text-align:right;}
  .gi-ind{max-width:170px;}
  .gm-chg{display:inline;margin-left:5px;}
  .gm-note-row td{padding-left:4px!important;}
}
.gm-f{padding:11px 21px 15px;font-size:11.5px;color:var(--ink3);line-height:1.72;border-top:1px solid var(--line2);margin-top:10px;}

/* ---- 通用微交互与渐入 ---- */
main section{animation:secIn .5s cubic-bezier(.4,0,.2,1) both;}
@keyframes secIn{from{opacity:0;transform:translateY(8px);}to{opacity:1;transform:none;}}
@media(prefers-reduced-motion:reduce){main section{animation:none;}}

/* ---- 视觉精修（v3.1）：选区 / 滚动条 / 焦点 / 打印 ---- */
::selection{background:rgba(47,85,232,.16);color:var(--ink);}
*::-webkit-scrollbar{width:10px;height:10px;}
*::-webkit-scrollbar-thumb{background:#CBD4E6;border-radius:999px;border:2px solid transparent;background-clip:content-box;}
*::-webkit-scrollbar-thumb:hover{background:#AEBBD6;background-clip:content-box;}
*::-webkit-scrollbar-track{background:transparent;}
:focus-visible{outline:2px solid var(--brand);outline-offset:2px;border-radius:8px;}
@media print{.topbar,.btn-refresh,.btn-copy,.year-entry{display:none !important;}main section{animation:none;}}

/* ---- 视觉精修（v4）：首屏光效 / 卡片层次 / 区块徽标 / 行悬停 ---- */
.hero-card{position:relative;overflow:hidden;}
.hero-card::after{content:'';position:absolute;inset:0;pointer-events:none;
  background:radial-gradient(620px 260px at 88% -34%, rgba(90,120,255,.16), transparent 62%),
             radial-gradient(460px 220px at -8% 130%, rgba(15,163,180,.12), transparent 60%);}
.hero-kpis .hkpi{transition:transform .2s cubic-bezier(.4,0,.2,1), box-shadow .2s ease;}
.hero-kpis .hkpi:hover{transform:translateY(-2px);box-shadow:var(--shadow);}
.hero-kpis .hkpi .v{letter-spacing:-.01em;}
.sec-head h2 .no{background:linear-gradient(140deg,var(--brand),var(--teal));
  -webkit-background-clip:text;background-clip:text;color:transparent;}
.radar-wrap{border-radius:var(--r-md);background:linear-gradient(180deg,#FBFCFE,#F6F9FE);padding:8px 6px 4px;}
tbody tr{transition:background .15s ease;}
tbody tr:hover td{background:#F6F8FE;}
@media(prefers-reduced-motion:reduce){.hero-kpis .hkpi,.card{transition:none;}}

/* ===== 做盘信号：结构性风险分组 ===== */
.sig-group{margin-top:12px}
.sig-group+.sig-group{margin-top:16px}
.sig-g-h{font-size:14px;font-weight:800;color:var(--ink);display:flex;align-items:baseline;gap:8px;margin-bottom:8px}
.sig-g-h span{font-size:12px;font-weight:500;color:var(--ink3)}
.sig-disclaimer{margin-top:14px;padding:10px 12px;border-radius:10px;background:#f4f6fb;color:var(--ink2);font-size:12px;line-height:1.7}
/* ===== 市场打新经验对照卡 ===== */
.ec-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(280px,1fr));gap:10px;margin-top:4px}
.ec-row{display:flex;gap:10px;padding:12px 12px;border-radius:12px;background:#f8fafc;border:1px solid #eef1f6}
.ec-badge{flex:0 0 24px;width:24px;height:24px;border-radius:50%;display:flex;align-items:center;justify-content:center;font-weight:800;font-size:14px;color:#fff}
.ec-good .ec-badge{background:#1FA463}.ec-warn .ec-badge{background:#E8890C}.ec-neutral .ec-badge{background:#8A94A6}.ec-wait .ec-badge{background:#5B7BFF}
.ec-body{min-width:0}
.ec-k{font-size:13px;font-weight:800;color:var(--ink);display:flex;align-items:center;gap:8px;margin-bottom:3px}
.ec-k em{font-style:normal;font-size:11px;font-weight:700;padding:1px 7px;border-radius:20px;background:#eef1f6;color:var(--ink2)}
.ec-good .ec-k em{background:#e3f6ec;color:#157f4c}.ec-warn .ec-k em{background:#fdf0dd;color:#b56b08}.ec-wait .ec-k em{background:#e7ecff;color:#3451d8}
.ec-v{font-size:12.5px;line-height:1.65;color:var(--ink2)}
/* ===== 保荐人层级标签 ===== */
.sp-list{display:inline-flex;flex-wrap:wrap;gap:6px}
.sp-chip{display:inline-flex;align-items:center;gap:6px;padding:4px 10px;border-radius:20px;font-size:12.5px;font-weight:600;border:1px solid #e6e9f0;background:#fff;max-width:100%}
.sp-chip i{font-style:normal;font-size:11px;font-weight:800;padding:0 7px;border-radius:20px;color:#fff;line-height:17px}
.sp-chip.t-1{border-color:#bcd9ff;background:#f0f6ff}.sp-chip.t-1 i{background:#2f6bff}
.sp-chip.t-2{border-color:#cfe8dd;background:#f1faf5}.sp-chip.t-2 i{background:#1FA463}
.sp-chip.t-3{border-color:#e6e0cf;background:#fbf7ea}.sp-chip.t-3 i{background:#b08a2e}
.sp-cap{display:block;margin-top:7px;font-size:12px;color:var(--ink3)}
.sp-row .dl-v{max-width:100%}
@media(max-width:640px){.ec-grid{grid-template-columns:1fr}.sp-chip{font-size:12px}}'''

_JS = r'''let D = window.__IPO_DATA__;
let DIMS = D.dims, STOCKS = D.stocks;
let GREY = window.__IPO_GREY__ || {};
let cur = null, mode = 'open';

/* ---------- 文案配置 ---------- */
const DIM_DESC = {
  issuer: '看“谁来定价、卖多少钱”。保荐人按名单分一线／二线／中小三档，一线＋18、二线＋8、中小不加分；判定为对保荐人名称做归一化子串匹配（忽略繁简、空格与标点），先一线后二线，命中即定档（一线优先，联席保荐取最高档）。在「历史数据」板块点一／二／中小标签可展开各档机构清单。募资规模越大，机构定价认可度越高；-B 未盈利生物科技、-P 特专科技因基本面不确定性与 18A/18C 章节适用，作相应下调。',
  cornerstone: '看“谁在锁仓、锁多久”。明星基石（主权基金、顶级资管、产业资本，如高瓴、红杉、淡马锡、GIC、中信系等）越多，上市后抛压越小、信心越足；无基石或基石名单无知名机构则下调。含老股销售（原始股东套现）扣分，基石设 6 个月以上锁定期加分。',
  heat: '看“散户抢不抢”。优先采用华富财经《新股情報》逐家券商孖展明细汇总出的实时超购倍数（辉立、富途、盈立、耀才、華盛等），其次用已公布配发结果的香港公开发售认购倍数，招股中暂无数据时以公开发售初始占比代理——占比越小、货量越少，越容易被杠杆资金推高。',
  institution: '看“机构认不认”。国际配售认购倍数是机构需求的最直接信号（≥10 倍为火热）；是否设超额配股权（绿鞋）、是否有稳定价格操作人，决定上市后的护盘力度。',
  valuation: '看“价格贵不贵、安全垫厚不厚”。招股价区间越窄代表定价信心越足；最终上限定价压缩二级空间、下限定价留出安全垫；留有发售价下调后门则扣分；一手入场费过低或过高作修正。',
  structure: '看“货量怎么分”。香港公开发售初始占比越小，散户可分配货量越少；机制B（比例固定、不回拨）使机构锁筹、上市初流通盘更小；机制A 热度过高时会回拨放大散户货量；含老股销售或所属赛道偏冷则下调。',
  funding: '看“钱够不够分”。统计标的招股截止日当天仍处于招股期的新股数量（含自身，至少 1 只），同期标的越多，孖展额度与申购资金越容易被摊薄，得分越低。',
  connect: '看“能不能进港股通”。港股通为三级筛选：①先入恒生综合指数母池——按「上市总市值」（全部已发行股份 × 股价）对照动态门槛（现阶段约 93 亿港元，随市值分布浮动）；②按市值归入大型／中型／小型股指数；③小型股再验「H股市值 ≥50 亿港元」方可正式纳入。本页以上市总市值对照母池门槛给出还需上涨多少；普通标的按半年度检讨（6 月／12 月底数据为基准，9 月／3 月生效）。'
};
const M_RULES = [
  {name:'发行人与保荐人', subs:[
    ['保荐人层级','分三档，取自招股章程「參與全球發售的各方」，为相对分层而非官方评级。<b>一线（＋18 分）</b>：中金（中國國際金融）／中信（含中信里昂、中信建投）、華泰、招銀國際、海通國際、建銀國際、中銀國際、摩根士丹利／大摩、高盛、瑞銀／UBS、摩根大通／J.P. Morgan／小摩、美銀／美林、滙豐／HSBC、花旗／Citi、德意志、瑞信、里昂／CLSA。　<b>二线（＋8 分）</b>：中銀、工銀、交銀、農銀、光大、國泰君安、海通、招商、東方、廣發、申萬宏源、興證、天風、國信、平安、中國銀河、國金、渣打、星展／DBS、大和、野村、麥格理、巴克萊、法巴、東方匯理／CICC。　<b>中小（＋0 分）</b>：其余投行。判定：对保荐人名称做<b>归一化子串匹配</b>（忽略繁简、空格与标点），<b>先比一线、再比二线，命中即定档</b>（一线优先，如「中銀國際」虽含二线词「中銀」，仍先判一线）；联席保荐取最高档。可在「历史数据」板块点击一／二／中小标签展开各档机构清单。'],
    ['募资规模','募资 ≥20 亿港元 ＋16；10–20 亿 ＋10；5–10 亿 ＋6；2–5 亿 ＋2。募资越大，代表机构对该价格的认可度越高。'],
    ['上市路径','-B 未盈利生物科技 −6；-P 特专科技（18C）−3。未盈利与特殊章节标的的基本面不确定性更高。']
  ]},
  {name:'基石与锁仓结构', subs:[
    ['基石有无','引入基石投资者 ＋6；未引入 −10。基石是长线锁仓资金，能显著降低上市初的抛压。'],
    ['明星基石','≥3 家明星基石 ＋20；1–2 家 ＋13。明星基石指主权基金（淡马锡、GIC、卡塔尔投资局）、顶级资管（高瓴、红杉、贝莱德、富达）、产业资本（腾讯、比亚迪）与头部私募（中信、正心谷等）。'],
    ['老股与锁定','含销售股份（老股套现）−8；基石设 6 个月以上锁定期 ＋4。']
  ]},
  {name:'市场热度与情绪', subs:[
    ['孖展倍数','优先取华富财经《新股情報》逐家券商孖展明细汇总的实时超购倍数：&gt;1000×→98；300–1000×→92；100–300×→85；50–100×→77；15–50×→67；5–15×→56；1–5×→46；不足 1×→36。'],
    ['公开认购倍数','已公布配发结果的，按最终香港公开发售认购倍数同档折算，并披露有效申请份数。'],
    ['招股中代理','暂无认购数据时，用公开发售初始占比代理：≤10% → 70；10–15% → 62；&gt;15% → 54。占比越小货量越少，越易被杠杆资金推高。']
  ]},
  {name:'机构认可度', subs:[
    ['国际配售倍数','≥10× ＋26；5–10× ＋17；2–5× ＋8；&lt;2× −8。国际配售是机构需求最直接的信号。'],
    ['绿鞋','设超额配股权（绿鞋）＋10；无绿鞋 −6。绿鞋是上市初的护盘机制。'],
    ['稳定价格操作人','设稳定价格操作人 ＋6。']
  ]},
  {name:'估值与定价', subs:[
    ['价格区间','区间 ≤3% → 80 分；3–8% → 73；8–15% → 65；&gt;15% → 56。区间越窄，定价信心越足。'],
    ['定价位置','最终下限定价 ＋8（为二级留出安全垫）；上限定价 −6（压缩二级空间）。'],
    ['后门与入场费','留有发售价下调后门 −8；一手入场费 ≤3000 港元 ＋6、3000–8000 ＋2、&gt;20000 −6。']
  ]},
  {name:'筹码与发售结构', subs:[
    ['公开发售占比','初始占比 ≤10% ＋8（货量小）；≥15% −6（散户货量偏多）。'],
    ['回拨机制','机制B（比例固定、不回拨）＋6；机制A 最高可回拨 −3。'],
    ['绿鞋与老股','有绿鞋 ＋6；含老股销售 −6。'],
    ['赛道热度','热门赛道（AI·算力、半导体、机器人、创新药、新能源）不加不减；冷门赛道（物管内房、传统制造）−4。']
  ]},
  {name:'资金与档期冲突', subs:[
    ['同期新股','同期 1 只 → 92 分；2 只 → 80；3 只 → 68；4 只 → 58；≥5 只 → 46。同期标的越多，孖展额度与申购资金越容易被摊薄。']
  ]},
  {name:'入通预期', subs:[
    ['市值门槛','以上市市值对照港股通动态市值门槛（约 100 亿港元）：达标 → 84 分；还差 ≤40% → 70；40%–150% → 56；150%–400% → 44；差距更大 → 34。'],
    ['纳入条件','还须成为恒生综合指数成分股，普通标的按半年度检讨（6 月／12 月底数据为基准，9 月／3 月生效），通常是“先达标、再等下个窗口”。']
  ]}
];
const DUAL_RULES = [
  ['成色分（打新价值）','八维加权求和（见上方各维细则），衡量标的本身「值不值得打」。'],
  ['入场分（资金效率）','＝ 成色分 − 拥挤扣分，衡量「此刻下场」的性价比。把「值得关注」与「现在能不能进」分成两档看：成色高但拥挤时，宜降杠杆或只做小仓。'],
  ['拥挤扣分','① 认购（孖展）超购 >2000× 扣 14；>1000× 扣 11；>500× 扣 8；>200× 扣 5；>100× 扣 3。② 一手入场费 >2 万港元扣 6、>1 万扣 3。③ 同期在招新股 ≥5 只扣 5、≥4 只扣 3。④ 招股价区间 >20% 扣 3。合计封顶 30 分。'],
  ['入场时机灯','拥挤扣分 ≥8 → 过热慎打；入场分 ≥60 且成色分 ≥60 → 积极可打；入场分 ≥55 → 可打；≥48 → 观望；否则回避。']
];
const PLAYBOOK = [
  ['申购端','01',[
    ['看招股期','港股招股期通常 3–5 个交易日，最后一天中午前后截止，具体以招股公告为准。'],
    ['分清甲、乙组','香港公开发售分甲组（申购总额≤500 万港元）与乙组（&gt;500 万），热门票乙组中签更稳但占用资金大。'],
    ['算融资成本','孖展放大申购额但利息按天计；超购越高中签率越低，杠杆成本要与预期收益一起算。'],
    ['看回拨机制','机制A 按超购倍数回拨（上限通常 50%），机制B 公开发售比例固定不回拨，小盘票货量锁定、上市初流通盘更小。'],
    ['分配额度','同日多只招股时，把资金集中给评分更高、货量更小、题材更正的标的，避免平均用力。']
  ]],
  ['卖出端','02',[
    ['先看暗盘','部分券商提供暗盘（上市前一交易日收盘后时段），可提前离场锁定利润或止损。'],
    ['首日无涨跌幅','港股新股首日不设涨跌幅，波动远大于 A 股，务必提前想好卖点。'],
    ['盯开盘承接','承接弱、冲高回落要及时走；资金活跃、量价配合可继续持有观察。'],
    ['分批止盈','不确定时拆两笔：先走一半落袋，剩余看盘中走势，既不卖飞也能保住部分收益。']
  ]],
  ['风控','03',[
    ['破发即亏','港股打新不是稳赚，破发即亏损，孖展杠杆会成倍放大亏损。'],
    ['冷门票未必好','认购不足可能 100% 中签，实则上市首日抛压集中，需谨慎。'],
    ['基本面别缺位','留意客户集中度、持续经营能力、财务真实性等红线，识别“噱头型”新股。'],
    ['控制杠杆与仓位','不要满仓打新，单只孖展倍数留足安全垫，先算清最坏情况下的亏损承受度。']
  ]],
  ['基本面自查','04',[
    ['先看三张表','招股章程「財務資料」含利润表、资产负债表、现金流量表，分别看盈利、家底与利润含金量。'],
    ['利润≠现金','重点看经营活动现金流净额是否为正、与利润是否匹配，高利润不等于现金充裕。'],
    ['资产质量红旗','存货增速远高于营收、商誉/无形资产占比过高且不清、在建工程长期不转固，都可能是警号。'],
    ['对标同行','关键财务比率与同赛道横向比较，估值明显高于同行的标的破发安全垫更薄。']
  ]]
];

/* ================= 一手中签率模型（11 只真实配售锚点标定 · 2026-11/12） =================
 * 锚点（公开发售超购 / 公开手数 / 实际一手中签率）：
 *   登临 2.1× / 12k手 / 100% · 宏芯宇 2.4× / 15k / 100% · 国星 3.4× / 30k / 60%
 *   芯德 9.8× / 21k / 80% · 一微 14× / 14k / 50% · 袁记 22.6× / 16k / 10%
 *   远信 1389× / 11.5k / 5% · 新荷花 2191× / 13k / 2% · 微亿 2543× / 37k / 10%
 *   贝斯特 2869× / 8k / 1% · 先通 5229× / 13k / 1.5%
 * 规律：冷温区（<15×）红鞋强保底；中温区随超购快速下降；超热区（≥1000×）
 *       点值主要由「公开盘子手数 L」决定——盘子越大，同超购下一手中签越高（微亿 vs 贝斯特）。
 * 冷温区簿记行对一手党 vs 多手户的分配自由裁量很大（同 3–10× 实测 60–100%），
 * 故该区用宽区间呈现，不假精确。 */
const R_ANCHOR = [[1,1],[2,1.41],[3,1.73],[4,2],[5,2.24],[10,3.16],[20,4.47],[30,5.48],[40,6.33],
  [50,7.07],[100,10],[200,14.14],[400,20],[600,24.5],[800,36.56],[1000,40.88],[1200,44.78],
  [1400,48.38],[1600,51.72],[1800,54.85],[2000,57.81],[2400,63.33],[2800,68.42]];
const R_CAP = 95;                   /* 末段外推的优势上限 */
const ENTRY_FEE_RATE = 1.01008;     /* 入场费 = 每手股数 * 上限价 * (1+交易费) */
const CONNECT_GATE_HKD = 93.03e8;   /* 港股通纳入市值门槛（恒生综指小型股动态准入线，近期约 93 亿，与评分模型同名同源） */
const CONNECT_GATE_YI = 93;         /* 上述门槛的展示用整数（亿港元），避免与模型口径打架 */
const AB_LIMIT_HKD = 5000000;       /* 甲/乙组分界：申购总额 500 万港元 */

/* 一手中签率点值（%）。X=公开发售超购（最终或孖展等效），L=公开发售初始可配手数
   四段连续衔接（冷温区 → S 形过渡带 → 中温区 → 超热区），全程无阶跃 discontinuity。 */
const FHR_A = 12, FHR_B = 24;                    /* 过渡带（对数刻度）；拉宽以压平中段斜率 */
const FHR_PA = 100*Math.pow(FHR_A/2.0, -0.32);   /* 过渡带起点 ≈56.4%（与冷温区末端重合） */
const FHR_PB = 10;                               /* 过渡带终点 ≈10%（约对应袁记 22.6× 实配） */
function hotBase(X){                             /* 超热区基准：关键点 (1000,5)(2000,3)(3000,1.5)，
                                                    边界处按 ±100 倍宽带平滑过渡，消除 2000/3000× 阶跃 */
  const ss=(t)=>(t<=0?0:t>=1?1:t*t*(3-2*t));
  if(X<1900) return 5;
  if(X<2100) return 5+(3-5)*ss((X-1900)/200);
  if(X<2900) return 3;
  if(X<3100) return 3+(1.5-3)*ss((X-2900)/200);
  return 1.5;
}
function firstHandRate(X, L){
  if(X == null || isNaN(X)) return null;
  L = L || 13000;
  if(X < 1) return 100;                         /* 认购不足：红鞋保底，接近 100% */
  const logX = Math.log10(X);
  let p;
  if(X < FHR_A){
    /* 冷温区：2×≈100% 缓降到 12×≈56%（锚点登临/宏芯宇/一微） */
    p = 100 * Math.pow(Math.max(X,2)/2.0, -0.32);
    p = Math.min(100, Math.max(50, p));
  } else if(X < FHR_B){
    /* 过渡带：12×≈56% 经 S 形（端点斜率为 0）平滑降到 24×≈10%，
       取代旧版 14×→22.6× 的陡降，20× 一带相邻斜率显著变缓 */
    const t = (logX - Math.log10(FHR_A)) / (Math.log10(FHR_B) - Math.log10(FHR_A));
    const s = t*t*(3-2*t);
    p = FHR_PA + (FHR_PB - FHR_PA) * s;
  } else if(X < 1000){
    /* 中温区：24×≈10% 对数缓降到 1000×≈5% */
    const t = (logX - Math.log10(FHR_B)) / (Math.log10(1000) - Math.log10(FHR_B));
    p = FHR_PB * Math.pow(5/FHR_PB, t);
  } else {
    /* 超热区：基准随超购连续下降，再按公开盘子手数相对 13000 手修正 */
    const f = Math.min(3.0, Math.max(0.55, L/13000));
    p = Math.min(15, hotBase(X) * f);
  }
  return Math.round(p*10)/10;
}
/* 预测区间 [lo,hi]：冷温区宽（簿记裁量大），中温区收窄，超热区最窄（锚点密集、最可比） */
function firstHandRange(X, L){
  const p = firstHandRate(X, L);
  if(p == null) return null;
  if(X < 1) return [90, 100];
  let half;
  if(X < 14) half = Math.max(12, p*0.35);
  else if(X < 1000) half = Math.max(2.5, p*0.4);
  else half = Math.max(0.5, p*0.5);
  let lo = Math.max(X >= 1000 ? 0.3 : 1, p-half), hi = Math.min(100, p+half);
  return [Math.round(lo*10)/10, Math.round(hi*10)/10];
}
/* 同档真实锚点文案（用于页面“参考别家/历史实配”） */
function sameBandAnchor(X, L){
  const lotText = (v)=>v>=10000?(v/1000).toFixed(0)+'k':String(v);
  if(X==null) return '';
  if(X<15) return '同档实配：宏芯宇 2.4×→100%、登临 2.1×→100%、芯德 9.8×→80%、一微 14×→50%（一手党占比差异大）';
  if(X<1000) return '同档实配：袁记食品 22.6×→10%';
  if(X<2000) return '同档实配：远信储能 1389×→5%';
  if(X<3000) return (L>=20000) ? '同档实配：微亿智造 2543× / 37k手→10%（盘子大）'
            : '同档实配：新荷花 2191× / 13k手→2%、贝斯特 2869× / 8k手→1%（盘子小）';
  return '同档实配：先通医药 5229× / 13k手→1.5%、酷芯 4516×→约1%';
}
function advantageRatio(hands){
  if(hands <= R_ANCHOR[0][0]) return R_ANCHOR[0][1];
  for(let i=0;i<R_ANCHOR.length-1;i++){
    const [s0,r0]=R_ANCHOR[i], [s1,r1]=R_ANCHOR[i+1];
    if(hands>=s0 && hands<=s1){
      const t=Math.log(hands/s0)/Math.log(s1/s0);
      return r0+(r1-r0)*t;
    }
  }
  /* 超过最大锚点（如顶头槌）：按末段对数斜率外推并设上限 */
  const [s0,r0]=R_ANCHOR[R_ANCHOR.length-2], [s1,r1]=R_ANCHOR[R_ANCHOR.length-1];
  const slope=(r1-r0)/Math.log(s1/s0);
  return Math.min(R_CAP, r1+slope*Math.log(hands/s1));
}
/* 机制A 回拨后的香港公开发售比例（%）；机制B 不回拨 */
function clawbackRatio(M){
  if(M<15) return 10;
  if(M<50) return 30;
  if(M<100) return 40;
  return 50;
}
/* 等效超购倍数：开启回拨时，货量变大、等效拥挤度下降 */
function effectiveMultiple(rawM, hkRatio0, useClaw){
  if(!useClaw) return rawM;
  const ratio = clawbackRatio(rawM);
  return rawM * hkRatio0 / ratio;
}
/* 期望获配手数的稳健估计：低概率时≈中签率*1（多为1手），高概率饱和后≈hands*基础配售率 */
function expectedHands(hands, Meff, L){
  const p1 = firstHandRate(Meff, L);
  const baseRate = p1/100;                 /* 每“一手申请单位”的基础获配概率 */
  let exp = hands * baseRate;              /* 与申购手数成比例的期望获配 */
  if(exp > hands) exp = hands;
  return exp;
}

/* 申购手数档位（固定小档 + 依据入场费动态的甲尾/乙头/顶头槌） */
function buildTiers(o){
  const lot = o.lot||100;
  const px = o.price_cap||o.price_floor||0;
  const entry = lot*px*ENTRY_FEE_RATE;
  const hkShares = o.hk_shares || Math.round((o.offer_shares||0)*(o.hk_ratio||10)/100);
  const L = hkShares/lot;                  /* 公开发售初始可配手数 */
  const fixed = [1,2,3,4,5,10,20,30,40,50,100,200,400,600];
  const tiers=[];
  fixed.forEach(h=>tiers.push({hands:h, group: h*entry<=AB_LIMIT_HKD?'甲':'乙'}));
  const aHands = Math.floor(AB_LIMIT_HKD/entry);          /* 甲尾 */
  if(aHands>600) tiers.push({hands:aHands, group:'甲', tag:'甲尾'});
  const bHands = aHands+1;                                 /* 乙头 */
  tiers.push({hands:bHands, group:'乙', tag:'乙头'});
  if(L>0){ const top=Math.max(1,Math.round(L/2)); if(top>bHands) tiers.push({hands:top, group:'乙', tag:'顶头槌(约)'}); }
  /* 去重排序 */
  const seen=new Set(); const out=[];
  tiers.forEach(t=>{ if(!seen.has(t.hands)){seen.add(t.hands);out.push(t);} });
  out.sort((a,b)=>a.hands-b.hands);
  return {tiers, entry, L};
}

/* ---------- 通用工具 ---------- */
const FIRST_TIER=['中金','中信','華泰','华泰','摩根士丹利','Morgan Stanley','大摩','高盛','Goldman','瑞銀','瑞银','UBS','美銀','美银','J.P. Morgan','JPMorgan','小摩','摩根大通','招銀國際','招银国际','海通國際','海通国际','建銀國際','建银国际','中信建投','瑞信','滙豐','汇丰','HSBC','花旗','Citi','Citigroup','德意志','里昂','CLSA','中銀國際','中银国际','中國國際金融','中国国际金融','美林','美林證券','Merrill'];
const SECOND_TIER=['中銀','中银','工銀','工银','交銀','交银','農銀','农银','光大','國泰君安','国泰君安','海通','招商','東方','东方','廣發','广发','申萬','申万','興證','兴证','天風','天风','國信','国信','平安','渣打','星展','DBS','大和','Daiwa','野村','Nomura','麥格理','麦格理','Macquarie','巴克萊','巴克莱','法巴','東方匯理','CICC','中國銀河','中国银河','國金','国金'];
const SP_STRIP=/[\s\u3000\.·．・（）()【】\[\]，,、。;；:：\/\\\-—_]+/g;
function spN(s){ return String(s||'').replace(SP_STRIP,'').toLowerCase(); }
const FIRST_TIER_N=FIRST_TIER.map(spN), SECOND_TIER_N=SECOND_TIER.map(spN);
function tierOf(x){ const s=spN(x); if(!s) return ''; if(FIRST_TIER_N.some(k=>s.includes(k)))return '一线'; if(SECOND_TIER_N.some(k=>s.includes(k)))return '二线'; return '中小'; }
const TIER_ADD={'一线':18,'二线':8,'中小':0};
const TIER_ORDER=['一线','二线','中小'];
function tone(v){ if(v>=70) return '#1FA463'; if(v>=55) return '#E08A12'; if(v>=40) return '#D99245'; return '#D4302C'; }
function verdictOf(v){
  if(v>=70) return {t:'积极申购', c:'#1FA463', bg:'#E7F6EE'};
  if(v>=55) return {t:'谨慎申购', c:'#B97409', bg:'#FDF3E2'};
  if(v>=40) return {t:'观望', c:'#C07A2E', bg:'#FBEEE0'};
  return {t:'建议回避', c:'#D4302C', bg:'#FDECEC'};
}
/* 时机灯配色：成色分之外，叠加拥挤度后的「此刻能不能打」判断 */
const LIGHT_COLOR={'积极可打':['#1FA463','#E7F6EE'],'可打':['#1E8E5A','#E9F6EF'],
  '观望':['#C07A2E','#FBEEE0'],'过热慎打':['#D97706','#FEF3E2'],'回避':['#D4302C','#FDECEC']};
function lightTone(t){const a=LIGHT_COLOR[t]||['#5C6878','#EEF1F6'];return {c:a[0],bg:a[1]};}
/* 成色分与入场分的关系说明（悬浮提示用） */
const DUAL_TIP='成色分＝八维加权，衡量「值不值得打」；入场分＝成色分扣掉拥挤度，衡量「此刻下场的资金效率」。两者分开看：成色高但拥挤时，宜降杠杆或只做小仓。';
const fmt=(v,d=2)=>(v===null||v===undefined||v==='')?'—':Number(v).toFixed(d);
const money=v=>(v===null||v===undefined)?'—':(v/1e8).toFixed(2)+' 亿';
const md=d=>d? d.slice(5).replace('-','/'):'—';
function esc(s){return String(s==null?'':s).replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));}
function capNeeded(hands){ const o=cur.offer||{}; const px=o.price_cap||0; return hands*(o.lot||0)*px; }
function fmtCap(hkd){ if(hkd>=1e8) return (hkd/1e8).toFixed(2)+' 亿'; if(hkd>=1e4) return (hkd/1e4).toFixed(1)+' 万'; return Math.round(hkd).toLocaleString(); }
function hkFundsOf(o,r){ const c=o&&o.hk_shares, p=(r&&r.final_price!=null)?r.final_price:(o&&o.price_cap); return (c&&p)? c*p : null; }

/* 中签率格子配色：红(低)→琥珀(中)→绿(100%) */
function cellStyle(p, saturated){
  if(saturated || p>=99.5) return 'background:#E7F6EE;color:#1FA463;';
  let r,g,b;
  if(p<50){ const t=p/50; r=Math.round(212+(230-212)*t); g=Math.round(48+(140-48)*t); b=Math.round(44+(40-44)*t); }
  else { const t=(p-50)/50; r=Math.round(230+(31-230)*t); g=Math.round(140+(164-140)*t); b=Math.round(40+(99-40)*t); }
  return 'background:rgba('+r+','+g+','+b+',.13);color:rgb('+Math.round(r*.8)+','+Math.round(g*.75)+','+Math.round(b*.75)+');';
}

/* ---------- 雷达图（内联 SVG） ---------- */
let radarUid=1;
function radar(scores, names){
  const n=names.length, R=102, cx=210, cy=152;
  const pt=(i,r)=>{const a=-Math.PI/2+i*2*Math.PI/n;return [cx+r*Math.cos(a),cy+r*Math.sin(a)];};
  let grid='';
  [0.25,0.5,0.75,1].forEach(f=>{
    const pts=names.map((_,i)=>pt(i,R*f).map(v=>v.toFixed(1)).join(',')).join(' ');
    grid+='<polygon points="'+pts+'" fill="'+(f===1?'#F6F8FE':'#FFFFFF')+'" stroke="#E5EAF3" stroke-width="1"/>';
  });
  let axes='',labels='';
  names.forEach((nm,i)=>{
    const [x,y]=pt(i,R);
    axes+='<line x1="'+cx+'" y1="'+cy+'" x2="'+x.toFixed(1)+'" y2="'+y.toFixed(1)+'" stroke="#E5EAF3"/>';
    const [lx,ly]=pt(i,R+28);
    const anchor=Math.abs(lx-cx)<14?'middle':(lx>cx?'start':'end');
    labels+='<text x="'+lx.toFixed(1)+'" y="'+(ly+4).toFixed(1)+'" text-anchor="'+anchor+'" font-size="11.5" font-weight="700" fill="#5C6878">'+nm+'</text>';
  });
  const poly=scores.map((v,i)=>pt(i,R*Math.max(v,3)/100).map(x=>x.toFixed(1)).join(',')).join(' ');
  const uid='rg'+(radarUid++);
  const dots=scores.map((v,i)=>pt(i,R*Math.max(v,3)/100)).map(p=>'<circle cx="'+p[0].toFixed(1)+'" cy="'+p[1].toFixed(1)+'" r="3.8" fill="#3D5AF0" stroke="#fff" stroke-width="1.6"/>').join('');
  const defs='<defs><linearGradient id="'+uid+'" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#5B7BFF" stop-opacity=".38"/><stop offset="1" stop-color="#2C83D6" stop-opacity=".14"/></linearGradient></defs>';
  return '<svg viewBox="0 0 420 300" width="100%" role="img" aria-label="八维雷达图">'+defs+grid+axes+labels+
    '<polygon points="'+poly+'" fill="url(#'+uid+')" stroke="#3D5AF0" stroke-width="2.2" stroke-linejoin="round"/>'+dots+'</svg>';
}

/* ================= Hero ================= */
function renderHero(){
  const active=STOCKS.filter(s=>s.status==='招股中');
  const open=STOCKS.filter(isOpen);
  const pool=open.length?open:STOCKS;
  const avg=pool.length?(pool.reduce((a,s)=>a+s.total,0)/pool.length).toFixed(1):'—';
  const top=pool.slice().sort((a,b)=>b.total-a.total)[0];
  document.getElementById('updateTime').textContent='数据更新 '+D.generated_at;
  document.getElementById('hero').innerHTML=
    '<div class="hero-card">'+
      '<div class="hero-eyebrow"><span class="live"></span>港股新股 · 港交所披露易自动抓取</div>'+
      '<div class="hero-title">港股打新评分 · 中签率预测台</div>'+
      '<p class="hero-lede">自动解析招股公告与配发结果，从发行人保荐人、基石锁仓、市场热度、机构认可、估值定价、发售结构、资金档期、入通预期八个维度打出<b>成色分</b>；再扣除认购拥挤度得到<b>入场分</b>与入场时机灯，并按红鞋原则预测各申购手数下的中签率。成色分回答「值不值得打」，暗盘板块再用辉立、富途两套系统对照上市前一晚表现。</p>'+
      '<div class="hero-kpis">'+
        '<div class="hkpi"><div class="k">正在招股</div><div class="v">'+active.length+'<small> 只</small></div><div class="s">'+(active.map(s=>s.name).join('、')||'暂无')+'</div></div>'+
        '<div class="hkpi"><div class="k">待上市新股</div><div class="v">'+open.length+'<small> 只</small></div><div class="s">已上市/延迟 '+(STOCKS.length-open.length)+' 只沉底归档</div></div>'+
        '<div class="hkpi"><div class="k">平均成色分</div><div class="v">'+avg+'</div><div class="s">仅当期待上市 /100</div></div>'+
        '<div class="hkpi"><div class="k">成色最高</div><div class="v" style="font-size:18px;padding-top:5px">'+(top?esc(top.name):'—')+'</div><div class="s">'+(top?top.total+' 分 · '+top.verdict:'—')+'</div></div>'+
      '</div>'+
    '</div>';
}

/* ================= 打新日历 · 关键节点与倒计时 ================= */
function renderCalendar(){
  const el=document.getElementById('calendar'); if(!el) return;
  const oo=s=>s.offer||{};
  const list=STOCKS.filter(s=>{const x=oo(s); return isOpen(s)&&(x.start_date||x.close_date||x.pricing_date||x.listing_date);});
  if(!list.length){ el.innerHTML=''; return; }
  list.sort((a,b)=>{const x=(oo(a).listing_date||oo(a).close_date||''),y=(oo(b).listing_date||oo(b).close_date||'');
    return (x||'9999').localeCompare(y||'9999');});
  const today=new Date(); today.setHours(0,0,0,0);
  const dd=d=>{ if(!d) return null; const t=new Date(d+'T00:00:00'); if(isNaN(t.getTime())) return null; return Math.round((t-today)/864e5); };
  const node=(lab,d)=>{ const x=dd(d); const cls=x==null?'':(x<0?' done':(x===0?' now':'')); return '<span class="cal-node'+cls+'">'+lab+'<em>'+(d?md(d):'—')+'</em></span>'; };
  let hot=0;
  const rows=list.map(s=>{
    const x=oo(s); const dc=dd(x.close_date), dl=dd(x.listing_date);
    let st,sc;
    if(s.status==='招股中'){ hot++; sc='hot'; if(dc!=null&&dc>0){ st='距截止 '+dc+' 天'; } else if(dc===0){ st='今日截止'; } else { st='招股中'; } }
    else if(dl!=null&&dl>0){ st='距上市 '+dl+' 天'; sc='soon'; }
    else if(dl!=null&&dl<=0){ st='已上市'; sc='done'; }
    else { st=(s.status||'—'); sc=''; }
    return '<div class="cal-row">'+
      '<div class="cal-id"><span class="cal-code">'+s.code+'</span><span class="cal-name">'+esc(s.name)+'</span></div>'+
      '<div class="cal-track">'+node('招股',x.start_date)+node('截止',x.close_date)+(x.pricing_date?node('定价',x.pricing_date):'')+(x.listing_date?node('上市',x.listing_date):'')+'</div>'+
      '<div class="cal-st '+(sc||'')+'">'+esc(st)+'</div>'+
    '</div>';
  }).join('');
  el.innerHTML='<div class="cal"><div class="cal-h"><span>打新日历 · 关键节点</span>'+
    '<span class="cal-sub">招股 → 截止 → 定价 → 上市 · '+(hot?hot+' 只可申购':'当期均已截止')+'</span></div>'+rows+'</div>';
}

/* ================= 新股暗盘 · 二套（辉立 / 富途） ================= */
function renderGrey(){
  const el=document.getElementById('grey'); if(!el) return;
  const g=GREY||{};
  const sys=g.systems||[], items=g.items||[];
  if(!sys.length && !items.length){ el.innerHTML=''; return; }
  const today=new Date(); today.setHours(0,0,0,0);
  const dd=d=>{ if(!d) return null; const t=new Date(d+'T00:00:00'); if(isNaN(t.getTime())) return null; return Math.round((t-today)/864e5); };
  const sysCard=sy=>{
    const cls=sy.id==='futu'?'ft':'ph';
    const badge=sy.id==='futu'?'富':'辉';
    return '<div class="gm-col '+cls+'">'+
      '<div class="gm-ch"><span class="gm-badge">'+badge+'</span>'+
        '<div><div class="gm-cn">'+esc(sy.name)+'</div><div class="gm-cv">'+esc(sy.venue||'')+'</div></div>'+
        '<span class="gm-tag">'+esc(sy.tone||'')+'</span></div>'+
      '<div class="gm-share">'+esc(sy.share||'')+'</div>'+
      '<div class="gm-desc">'+esc(sy.note||'')+'</div>'+
      '<div class="gm-brk"><b>接入券商</b>（公开整理，以券商实际为准）：'+ (sy.brokers||[]).map(esc).join(' · ') +'</div>'+
      (sy.watch?'<a class="gm-link" href="'+esc(sy.watch)+'" target="_blank" rel="noopener">查看行情入口 →</a>':'')+
    '</div>';
  };
  const pxCell=(v,chg)=>{
    if(v==null||v==='') return '<span class="wait">未披露</span>';
    let cls='', tag='';
    if(chg!=null){ cls=chg>0?' up':(chg<0?' down':' flat'); tag='<span class="gm-chg'+cls+'">'+(chg>0?'+':'')+chg.toFixed(2)+'%</span>'; }
    return '<span class="gm-px'+cls+'">'+esc(v)+'</span>'+tag;
  };
  const rowHtml=it=>{
    const greyD=dd(it.grey_date);
    let ctd='';
    if(greyD!=null){ if(greyD>0) ctd='<span class="gm-ctd soon">'+greyD+' 天后</span>'; else if(greyD===0) ctd='<span class="gm-ctd now">今日</span>'; else ctd='<span class="gm-ctd done">已收盘</span>'; }
    const v0=v=> (v!==''&&v!=null)?esc(v):'<span class="wait">—</span>';
    const isWait=it.grey_status!=='已收暗盘';
    const stcls=isWait?(it.grey_status==='今日暗盘'?' now':' soon'):' done';
    const dot=isWait?(it.grey_status==='今日暗盘'?' now':' soon'):' done';
    const ind=it.industry?'<span class="gi-ind">'+esc(it.industry)+'</span>':'';
    const lot=it.lottery?'<span class="gi-sub">中签 '+esc(it.lottery)+'</span>':'';
    const note=it.grey_note?'<tr class="gm-note-row" hidden><td colspan="6"><div class="gm-noteb">口径说明</div>'+esc(it.grey_note)+'</td></tr>':'';
    const noteBtn=it.grey_note?'<button class="gm-note-btn" type="button" aria-label="展开口径说明">口径</button>':'';
    return '<tr class="gi-row '+(isWait?'is-wait':'is-done')+'">'+
      '<td><div class="gi-co"><span class="gi-dot '+dot+'"></span><span class="nm">'+esc(it.name)+'</span><span class="cd">'+esc(it.code)+'</span></div>'+
        '<div class="gi-meta">'+ind+'<span class="gm-st '+stcls+'">'+esc(it.grey_status||'')+'</span></div></td>'+
      '<td class="num gi-num"><div class="gi-main">'+(it.final_price!=null?esc(String(it.final_price)):'<span class="wait">待定</span>')+'</div>'+lot+'</td>'+
      '<td class="num">'+v0(it.oversub)+'</td>'+
      '<td><div class="gi-main gi-dt">'+(it.grey_date?md(it.grey_date):'<span class="wait">未定</span>')+ctd+'</div>'+
        '<div class="gi-sub">'+(it.listing_date?'上市 '+md(it.listing_date):'')+'</div></td>'+
      '<td class="gm-pxcell">'+pxCell(it.phillip,it.phillip_chg)+'</td>'+
      '<td class="gm-pxcell"><div class="gi-ft">'+pxCell(it.futu,it.futu_chg)+'</div>'+noteBtn+'</td>'+
    '</tr>'+note;
  };
  el.innerHTML='<div class="gm-wrap">'+
    '<div class="gm-h"><h3>新股暗盘 · <span class="gm2">二套</span>对照</h3><span class="gm-s">'+esc(g.session||'')+'</span></div>'+
    '<p class="gm-note">暗盘在新股正式挂牌的<b>前一个交易日收市后</b>由券商内部撮合成交，被视为大盘正式开盘前的先行指标。市场基本由「辉立系」与「富途系」<b>两大独立系统</b>分治，系统之间互不联通、报价常有价差——同一只新股，两套系统价格可能相差 2%–5%。</p>'+
    '<div class="gm-cols">'+sys.map(sysCard).join('')+'</div>'+
    (items.length?'<div class="gm-tbl"><div class="gm-tbl-h">暗盘日程 · 公开超购 / 二套收盘<span class="gm-tbl-n">共 '+items.length+' 只 · 默认显示最近 10 只，上下滚动查看更多</span></div><div class="gm-scroll"><table class="gm-tab"><thead><tr>'+
      '<th>公司</th><th>定价 / 中签</th><th>公开超购</th><th>暗盘日 / 上市日</th><th>辉立暗盘</th><th>富途暗盘</th>'+
      '</tr></thead><tbody id="gmBody">'+items.map(rowHtml).join('')+'</tbody></table></div></div>':'')+
    '<div class="gm-f">辉立/富途分系统价据公开报道与第三方暗盘统计回填，未披露即标「未披露」，不以其他系统价格冒充；点每行末「口径」可展开来源与说明；实时报价仅在暗盘时段（16:15–18:30）的对应券商行情端可见。暗盘日按上市日前一交易日自动推算。数据来源：'+esc(g.source?g.source:'')+(g.generated_at?' · 更新 '+g.generated_at:'')+'</div>'+
  '</div>';
  const gmBody=document.getElementById('gmBody');
  if(gmBody){
    gmBody.addEventListener('click',e=>{
      const btn=e.target.closest('.gm-note-btn'); if(!btn) return;
      const tr=btn.closest('tr'); const note=tr.nextElementSibling;
      if(note&&note.classList.contains('gm-note-row')){
        const open=!note.hidden; note.hidden=open; btn.classList.toggle('on',!open);
        btn.textContent=open?'口径':'收起';
      }
    });
  }
}

/* ================= 顶部股票胶囊 ================= */
function renderStockTabs(){
  const el=document.getElementById('stockTabs');
  const order=[...STOCKS].sort((a,b)=>{
    const rk=s=>s.status==='招股中'?0:(s.status==='已上市'?2:(s.status==='延迟上市'?3:1));
    return rk(a)-rk(b)||(b.total||0)-(a.total||0);
  });
  el.innerHTML=order.map(s=>{
    const dot=s.status==='招股中'?' hot':'';
    const listed=isArchived(s)?' listed':'';
    return '<button class="stock-tab'+listed+'" data-code="'+s.code+'" aria-selected="'+(cur&&cur.code===s.code)+'">'+
      '<span class="st-dot'+dot+'"></span><span>'+esc(s.name)+'</span><span class="st-code">'+s.code+'</span></button>';
  }).join('');
  el.querySelectorAll('.stock-tab').forEach(b=>b.addEventListener('click',()=>{
    cur=STOCKS.find(x=>x.code===b.dataset.code);
    applyRealMargin(cur);
    renderStockTabs(); renderDetail(); renderLottery(); renderSim(); renderHistory();
    document.getElementById('sec-detail').scrollIntoView({behavior:'smooth',block:'start'});
  }));
}

/* 孖展/认购五卡：已公布配发结果 -> 以最终公开发售超购为准；招股中 -> 实时孖展；
   已上市股招股首日凌晨的不足额快照（<1×，如 0.3/0.0）不再当“超购倍数”展示，避免误导 */
function marginStripHtml(s,hkfTxt){
  const r=s.result||{}, m=s.margin||{};
  const finalX=(r.hk_oversub!=null && r.hk_oversub>0)?r.hk_oversub:null;
  const liveOk=(m.times!=null && m.times>=1);
  const liveX=liveOk?m.times:null;
  const listed=isArchived(s);
  const mdate=(m.date||'').slice(5,16);
  let demandV, demandK, demandS;
  if(finalX!=null){
    demandV=finalX.toFixed(1); demandK='公開發售超購（最終）';
    demandS='配发结果 · 最终口径'+(r.valid_apps?(' · 有效申请 '+(r.valid_apps>=10000?(r.valid_apps/10000).toFixed(1)+' 万':r.valid_apps.toLocaleString())+' 份'):'');
  }else if(liveX!=null && !listed){
    demandV=liveX.toFixed(0); demandK='孖展超購（實時）';
    demandS=(mdate?mdate+' · ':'')+(m.source||'华富财经《新股情報》');
  }else if(liveX!=null && listed){
    demandV=liveX.toFixed(0); demandK='招股期孖展（參考）';
    demandS=(mdate?mdate+' · 招股期快照，最终以配发为准':'');
  }else if(!listed && m.times!=null && m.times<1){
    demandV='<1'; demandK='孖展暫未足額'; demandS=(mdate?mdate+' · ':'')+'招股早期，券商借出尚少';
  }else{
    demandV='—'; demandK='公開發售超購'; demandS='暂无孖展明细';
  }
  const apps=r.valid_apps?((r.valid_apps>=10000)?(r.valid_apps/10000).toFixed(1)+' 万':r.valid_apps.toLocaleString()):null;
  return '<div class="mg-strip">'+
    '<div class="mg-card"><div class="k">'+demandK+'</div><div class="v">'+demandV+'<small> ×</small></div><div class="s">'+esc(demandS)+'</div></div>'+
    '<div class="mg-card"><div class="k">券商借出孖展額</div><div class="v">'+(m.total_yi!=null?m.total_yi.toFixed(2):'—')+'<small> 億</small></div><div class="s">'+(m.n_brokers?m.n_brokers+' 家券商合計（招股期）':'主要券商合計')+'</div></div>'+
    '<div class="mg-card"><div class="k">有效申請人數</div><div class="v">'+(apps||'—')+(apps?'':'')+'</div><div class="s">'+(apps?'配发结果披露':'待公布（配发结果）')+'</div></div>'+
    '<div class="mg-card"><div class="k">國際配售認購</div><div class="v">'+(r.intl_oversub!=null?r.intl_oversub.toFixed(2):'—')+(r.intl_oversub!=null?'<small> ×</small>':'')+'</div><div class="s">'+(r.intl_oversub!=null?'機構需求（最終）':'未披露')+'</div></div>'+
    '<div class="mg-card"><div class="k">公開發售集資額</div><div class="v">'+hkfTxt+'</div><div class="s">公開發售 × 定價（孖展倍數基數）</div></div>'+
  '</div>';
}
function marginFootnoteHtml(s){
  const m=s.margin||{}, finalX=s.result&&s.result.hk_oversub;
  if(finalX!=null){
    return '<div class="mg-note">已公布配發結果：<b>最終公開發售超購 '+finalX.toFixed(1)+'×</b> 為權威口徑；下方逐家券商孖展為招股期實時觀測（截至 '+esc((m.date||'').slice(0,10)||'—')+'），僅還原當時情緒，兩者口徑不同、不必相等。</div>';
  }
  if(m){
    return '<div class="mg-note">逐家明細口徑：各券商借出新股孖展額（億港元），合計 ÷ 香港公開發售集資額得超購倍數；來自華富財經《新股情報》每日匯總，券商自行上報、時點不同，招股早期倍數會偏低，僅供研判當日情緒，最終以配發結果為準。</div>';
  }
  return '<div class="mg-note">暫未接入孖展明細（華富財經《新股情報》最近窗口無該標的孖展稿），招股期可於券商 App 查詢實時超購。</div>';
}

/* 孖展逐家券商明细 */
function mgBrokerHtml(m){
  if(!m) return '';
  const br=m.brokers||{};
  const ent=Object.entries(br).sort((a,b)=>b[1]-a[1]);
  if(!ent.length) return '';
  const max=ent[0][1]||1;
  const bar=(v,cls)=>'<span class="mb-track'+(cls?' '+cls:'')+'"><i style="width:'+Math.max(3,v/max*100).toFixed(1)+'%"></i></span>';
  let rows=ent.map(([k,v])=>'<div class="mb-row"><span class="mb-n">'+esc(k)+'</span>'+bar(v)+'<span class="mb-v num">'+v.toFixed(2)+'<small>億</small></span></div>').join('');
  if(m.other_yi!=null){
    rows+='<div class="mb-row other"><span class="mb-n">其他總和</span>'+bar(m.other_yi,'o')+'<span class="mb-v num">'+m.other_yi.toFixed(2)+'<small>億</small></span></div>';
  }
  const total=(m.total_yi!=null)?('<span class="mb-total">合計 <b>'+m.total_yi.toFixed(2)+'</b> 億 · '+(m.n_brokers||ent.length)+' 家'+(m.other_yi!=null?'＋其他':'')+'</span>'):'';
  return '<div class="mg-brokers"><div class="mg-brokers-h">逐家券商借出孖展額 <span>截至 '+esc(m.date||'')+'</span></div>'+
    rows+'<div class="mg-brokers-f">'+total+'</div></div>';
}

/* ================= 评分详情 ================= */
function renderDetail(){
  const s=cur; if(!s){document.getElementById('detail').innerHTML='';return;}
  const o=s.offer||{}, r=s.result||{};
  const hkf=hkFundsOf(o,r), hkfTxt=hkf? (hkf>=1e8? (hkf/1e8).toFixed(2)+'<small> 億</small>' : Math.round(hkf/1e4).toLocaleString()+'<small> 萬</small>') : '—';
  const v=verdictOf(s.total);
  const lg=lightTone(s.light||'');
  const names=DIMS.map(d=>d.name), scores=DIMS.map(d=>s.scores[d.key]);
  const px=r.final_price||o.price_cap;
  const entry=(o.lot&&px)?Math.round(o.lot*px*ENTRY_FEE_RATE):null;
  document.getElementById('detailTag').textContent=s.code+' · '+s.status;

  const pills=[];
  pills.push(o.greenshoe?'<span class="pill on">绿鞋 有</span>':'<span class="pill off">绿鞋 无</span>');
  pills.push(o.cornerstone?'<span class="pill on">基石 有</span>':'<span class="pill off">基石 无</span>');
  if(o.mechanism_b) pills.push('<span class="pill on">机制B · 不回拨</span>');
  if(o.price_cut) pills.push('<span class="pill warn">降价后门 −'+o.price_cut+'%</span>');
  if(o.adjust_right) pills.push('<span class="pill">发售量调整权</span>');
  if(o.stabilizing) pills.push('<span class="pill on">稳定价格操作人</span>');
  if(o.sponsor) pills.push('<span class="pill '+(tierOf(o.sponsor)==='中小'?'off':'on')+'">保荐人 '+tierOf(o.sponsor)+'</span>');
  if(o.sector) pills.push('<span class="pill">赛道 '+esc(o.sector)+'</span>');
  if(o.has_oldshares) pills.push('<span class="pill warn">含老股销售</span>');

  let dimsHtml='';
  DIMS.forEach(d=>{
    const sc=s.scores[d.key];
    const hf=histFor(d.key,s);
    const hh=hf?('<details class="dh"><summary>历史数据 · '+esc(hf.short)+'</summary><div class="dh-b">'+hf.body+'</div></details>'):'';
    dimsHtml+='<div class="dim"><div class="r1"><div class="nm">'+d.name+'<span class="w">'+Math.round(d.weight*100)+'%</span></div>'+
      '<div class="sc" style="color:'+tone(sc)+'">'+sc+'</div></div>'+
      '<div class="bar"><i style="width:'+sc+'%;background:'+tone(sc)+'"></i></div>'+
      '<div class="why">'+esc(s.basis[d.key]||'')+'</div>'+hh+'</div>';
  });

  /* 关键日期轴 */
  const tl=[['招股開始',o.start_date],['招股截止',o.close_date],['定價日',o.pricing_date],['預計上市',o.listing_date]]
    .filter(x=>x[1]);
  const tlHtml=tl.map((x,i)=>'<div class="tl-item"><div class="tl-dot"><i></i></div><div class="tl-date">'+md(x[1])+'</div><div class="tl-label">'+x[0]+'</div></div>').join('');

  /* 入通分析 */
  const mcap = r.mcap_hkd || null;
  const GATE=CONNECT_GATE_HKD;
  let connHtml='';
  if(mcap){
    const gap=(GATE-mcap)/mcap*100;
    const ok=mcap>=GATE;
    connHtml+='<div class="dl-row"><span class="dl-k">港股通市值门槛（约）</span><span class="dl-v num">'+CONNECT_GATE_YI+' 亿港元</span></div>'+
      '<div class="dl-row"><span class="dl-k">上市市值</span><span class="dl-v num">'+(mcap/1e8).toFixed(1)+' 亿港元</span></div>'+
      '<div class="dl-row"><span class="dl-k">分析结果</span><span class="dl-v" style="color:'+(ok?'var(--green)':'var(--pos)')+'">'+
      (ok?'市值已达标，待纳入恒生综合指数后等检讨窗口':'市值不达标，需上涨约 '+gap.toFixed(0)+'%')+'</span></div>';
  }else{
    const f=s.funds_hkd||0;
    connHtml+='<div class="dl-row"><span class="dl-k">港股通市值门槛（约）</span><span class="dl-v num">'+CONNECT_GATE_YI+' 亿港元</span></div>'+
      '<div class="dl-row"><span class="dl-k">上市市值</span><span class="dl-v muted">配发结果公布后可得</span></div>'+
      '<div class="dl-row"><span class="dl-k">本次募资总额</span><span class="dl-v num muted">'+(f?(f/1e8).toFixed(2)+' 亿港元':'待披露')+'</span></div>'+
      '<div class="dl-row"><span class="dl-k">分析结果</span><span class="dl-v muted">'+
      (f<10e8?'招股期暂无法精确判定：募资规模偏小，需待上市后按「全部已发行股份 × 股价」的总市值核定母池门槛，再等检讨窗口':'招股期暂无法精确判定：入通以上市后总市值（含未发行股份）对照母池门槛核定，配发结果公布后本页自动更新')+
      '</span></div>';
  }
  connHtml+='<div class="dl-row"><span class="dl-k">检讨窗口</span><span class="dl-v muted">6/12 月底数据基准 · 9/3 月生效</span></div>';

  document.getElementById('detail').innerHTML=
    '<div class="stock-hero">'+
      '<div class="sh-tags"><span class="sh-badge solid">港股新股</span><span class="sh-badge">'+esc(s.status)+'</span>'+
        '<span class="sh-badge">'+(o.mechanism_b?'机制 B':'机制 A')+'</span></div>'+
      '<div class="sh-name">'+esc(s.name)+' <span style="font-family:var(--mono);font-size:16px;font-weight:700;opacity:.9">'+s.code+'.HK</span></div>'+
      '<div class="sh-price-line">'+
        (o.price_floor&&o.price_cap?'<span>招股價 <b>'+fmt(o.price_floor)+' – '+fmt(o.price_cap)+'</b> 港元</span>':'')+
        (entry?'<span>入場費 <b>'+entry.toLocaleString()+'</b> 港元</span>':'')+
        (o.start_date?'<span>招股 <b>'+o.start_date.replace(/-/g,'/')+'</b></span>':'')+
      '</div>'+
    '</div>'+
    '<div class="detail-grid">'+
      '<div class="card radar-card">'+
        '<div class="dhead"><div class="dc">'+s.code+' · '+esc(s.status)+'</div><div class="dn">'+esc(s.name)+'</div></div>'+
        '<div class="dual-score" title="'+esc(DUAL_TIP)+'">'+
          '<div class="ds-item"><div class="ds-k">打新成色分</div><div class="ds-v" style="color:'+tone(s.total)+'">'+s.total.toFixed(1)+'</div><div class="ds-s">八维加权 / 100</div></div>'+
          '<div class="ds-op">'+(s.crowd_pen?('<span class="ds-minus">−'+s.crowd_pen+'</span><span class="ds-op-l">拥挤</span>'):'<span class="ds-eq">＝</span>')+'</div>'+
          '<div class="ds-item"><div class="ds-k">入场分</div><div class="ds-v" style="color:'+tone(s.entry)+'">'+s.entry.toFixed(1)+'</div><div class="ds-s">'+(s.crowd_pen?('已扣拥挤 '+s.crowd_pen):'无拥挤扣分')+'</div></div>'+
        '</div>'+
        '<div class="radar-wrap">'+radar(scores,names)+'</div>'+
        '<div class="verdict-cta">'+
          '<span class="vd" style="color:'+v.c+';background:'+v.bg+'">成色 '+v.t+'</span>'+
          '<span class="vd" style="color:'+lg.c+';background:'+lg.bg+'">时机 '+esc(s.light||'')+'</span>'+
        '</div>'+
      '</div>'+
      '<div>'+
        '<div class="card" style="margin-bottom:14px"><div class="dims">'+dimsHtml+'</div>'+
          '<div class="advice-box" style="background:'+v.bg+';color:'+v.c+'"><b>打新成色 · '+v.t+'</b>：<span style="color:var(--ink2)">'+esc(s.advice)+'</span></div>'+
          '<div class="advice-box" style="background:'+lg.bg+';color:'+lg.c+';margin-top:10px"><b>入场时机 · '+esc(s.light||'')+'</b>：<span style="color:var(--ink2)">'+esc(s.light_desc||'')+'</span></div>'+
          '<div class="tagrow" style="margin:0 16px 16px">'+pills.join('')+'</div></div>'+
      '</div>'+
    '</div>'+

    '<div class="card block"><div class="block-h">拥挤度调整 <span class="en">CROWDING ADJUSTMENT</span></div>'+
      '<p class="block-note">成色分衡量「值不值得打」；入场分在此之上扣掉「过度拥挤」的代价——中签率被压低、单位资金效率变差。把「打新价值」与「此刻资金效率」分成两档看：成色高但拥挤时，宜降杠杆或只做小仓。</p>'+
      ((s.crowd_tags&&s.crowd_tags.length)?'<div class="crowd-box"><div class="crowd-h">本标的扣分项 · 合计 −'+s.crowd_pen+' 分</div><div class="crowd-tags">'+s.crowd_tags.map(t=>'<span class="crowd-tag">'+esc(t)+'</span>').join('')+'</div></div>':'<div class="crowd-box ok"><div class="crowd-h">无拥挤扣分</div><div class="crowd-tags"><span class="crowd-tag ok">当前拥挤度低，资金效率佳</span></div></div>')+
    '</div>'+

    expChecklistCard(s)+

    '<div class="card block"><div class="block-h">關鍵日期 <span class="en">KEY DATES</span></div><div class="timeline">'+tlHtml+'</div></div>'+

    '<div class="card block"><div class="block-h">發行詳情與機制 <span class="en">OFFER TERMS</span></div><div class="dl-grid two"><div class="dl">'+
      row('全球發售股數', o.offer_shares? o.offer_shares.toLocaleString()+' 股':'—')+
      row('發售價', (o.price_floor&&o.price_cap)? fmt(o.price_floor)+' – '+fmt(o.price_cap)+' 港元':(px?fmt(px)+' 港元':'—'))+
      (o.price_cut? row('發售價下調', '最低可降至 '+fmt(o.price_cap*(1-o.price_cut/100))+' 港元（−'+o.price_cut+'%）'):'')+
      row('集資金額（上限）', money(s.funds_hkd)+' 港元')+
      row('每手股數 / 入場費', (o.lot||'—')+' 股'+(entry?' / '+entry.toLocaleString()+' 港元':''))+
    '</div><div class="dl">'+
      row('香港公開發售', (o.hk_shares?o.hk_shares.toLocaleString()+' 股（初始 '+(o.hk_ratio||10)+'%）':'—'))+
      row('公開發售分配', o.mechanism_b? '機制B · 無強制回撥，最多可回撥至 '+(o.hk_ratio_max||15)+'%' : '機制A · 按超購倍數回撥（上限 50%）')+
      row('國際配售', (o.intl_shares?o.intl_shares.toLocaleString()+' 股（'+(100-(o.hk_ratio||10))+'%）':'—'))+
      row('超額配股權（綠鞋）', o.greenshoe?'有':'無')+
      sponsorRowHtml(o)+
    '</div></div></div>'+

    '<div class="card block"><div class="block-h">基石投資者與鎖倉 <span class="en">CORNERSTONE</span></div><div class="dl">'+
      row('基石投資者', o.cornerstone?'已引入（名单详见招股章程）':'未引入基石投资者', !o.cornerstone)+
      row('明星基石', (o.star_cornerstones&&o.star_cornerstones.length)?o.star_cornerstones.join('、'):'未识别到知名机构', !(o.star_cornerstones&&o.star_cornerstones.length))+
      row('老股銷售', o.has_oldshares?'含销售股份（老股套现）':'无', !o.has_oldshares)+
    '</div></div>'+

    '<div class="card block"><div class="block-h">入通分析 <span class="en">STOCK CONNECT</span></div><div class="dl">'+connHtml+'</div></div>'+

    '<div class="card block"><div class="block-h">做盘 / 炒作信号 <span class="en">PLAY SIGNALS</span></div>'+
      '<p class="block-note">汇集公开、可溯源的舆情信号：港交所官方「股權高度集中」警示、华富财经《新股情報》暗盘/爆炒稿、东方财富股吧散户帖与财经号自媒体对「莊家／廚師／炒家」等字眼的提及。仅作风险提示，<b>不作任何个别主体的「庄家」认定</b>，每条标注来源供自行核实。</p>'+
      signalBody(s)+
    '</div>'+

    '<div class="card block"><div class="block-h">孖展與認購 <span class="en">MARGIN &amp; DEMAND</span></div>'+
      marginStripHtml(s,hkfTxt)+
      mgBrokerHtml(s.margin)+
      marginFootnoteHtml(s)+
    '</div>'+

    '<div class="card block"><div class="block-h">基礎與角色數據 <span class="en">KEY DATA</span></div><div class="dl-grid two"><div class="dl">'+
      row('上市機制', o.mechanism_b?'B（公開發售固定比例）':'A（可回撥）')+
      row('招股期', (o.start_date||'—')+' 至 '+(o.close_date||'—'), false,true)+
      row('上市日期', o.listing_date||'—', false,true)+
      row('認購倍數（香港公開發售）', r.hk_oversub? r.hk_oversub.toFixed(1)+' ×':'待公布（招股中）', !r.hk_oversub)+
    '</div><div class="dl">'+
      row('所屬賽道', o.sector||'未識別', !o.sector)+
      row('國際配售認購', r.intl_oversub!=null? r.intl_oversub.toFixed(1)+' ×':'未披露', r.intl_oversub==null)+
      row('孖展超購（實時）', (s.margin&&s.margin.times!=null)? s.margin.times.toFixed(0)+' ×':'未接入', !(s.margin&&s.margin.times!=null))+
      row('同期在招新股', (s.concurrent!=null?s.concurrent+' 只':'—'))+
    '</div></div>'+
    '<div style="margin-top:6px"><a class="srclink" target="_blank" rel="noopener" href="'+((r.result_link||o.offer_link)||'#')+'">查看港交所原始公告 ↗</a></div>';

  /* 绑定回拨开关 */
  const cb=document.getElementById('clawSwitch');
  if(cb) cb.addEventListener('change',()=>renderLottery());
}
function row(k,v,muted,mono){
  return '<div class="dl-row"><span class="dl-k">'+k+'</span><span class="dl-v'+(muted?' muted':'')+''+(mono?' num':'')+'">'+(v==null?'—':v)+'</span></div>';
}
/* 市场打新经验对照：综合公开大V/券商框架的常见经验阈值，对该股数据逐条打勾/警示。
   仅作经验解读，不参与成色分计算（避免与八维重复计分）。 */
function expChecklistCard(s){
  const o=s.offer||{}, r=s.result||{};
  const X=(r.hk_oversub!=null)?r.hk_oversub:((s.margin&&s.margin.times>=1)?s.margin.times:null);
  const cs=o.cs_ratio_pct!=null?o.cs_ratio_pct:null;
  const fee=(o.lot&&(r.final_price||o.price_cap))?o.lot*(r.final_price||o.price_cap)*ENTRY_FEE_RATE:null;
  const t=tierOf(o.sponsor||'');
  const sponsors=splitSponsors(o.sponsor||'');
  const items=[];
  const add=(tone,k,v)=>items.push({tone,k,v});
  if(X==null) add('wait','认购热度','配发结果与足额孖展暂未公布，招股早期以初始公配占比代理，临近截止再看实时超购');
  else if(X>=100) add('good','认购热度','超购约 '+Math.round(X)+'×（≥100×），市场追捧度高、回拨至 50%，但需防过热与一手中签率极低');
  else if(X<15) add('warn','认购热度','超购约 '+X.toFixed(1)+'×（<15×），不触发回拨、散户货少，冷门小盘易被炒也易破发，分化大');
  else if(X>=15&&X<=100) add('warn','认购热度','超购约 '+Math.round(X)+'× 落在 15–100×“回拨尴尬区”：货已回拨给散户、情绪又非顶格，历史首日相对偏弱');
  else add('neutral','认购热度','超购约 '+Math.round(X)+'×，热度中性偏温');
  add(o.greenshoe?'good':'warn','绿鞋护盘',o.greenshoe?'设超额配股权（绿鞋），破发时稳定价格操作人可在30天内托价，有缓冲':'未设绿鞋，破发时缺少承销商稳价缓冲，波动更直接');
  if(o.cornerstone){
    if(cs!=null){
      if(cs>=40) add('good','基石背书','基石认购约占全球发售 '+cs+'%（≥40%），锁定6个月、初期抛压小，机构认可度高'+((o.star_cornerstones||[]).length?'，含知名机构':'，但仍需看名单成色'));
      else if(cs>=25) add('neutral','基石背书','基石占比约 '+cs+'%（25–40%），有一定锁仓与背书');
      else add('warn','基石背书','基石占比约 '+cs+'%（<25%），锁仓与背书偏弱');
    } else add('neutral','基石背书','已引入基石（名单见招股章程），占比未识别，建议核对是否含顶级机构/主权基金');
  } else add('warn','基石背书','未引入基石投资者，缺少上市前机构锁仓背书');
  if(!sponsors.length) add('wait','保荐人','保荐人待识别');
  else if(t==='一线') add('good','保荐人层级','含头部保荐人（'+sponsors.join('、')+'），定价与护盘历史口碑相对更强');
  else if(t==='二线') add('neutral','保荐人层级','最高为二线保荐人，护盘与定价能力中等');
  else add('warn','保荐人层级','均为中小保荐人，历史护盘能力一般，需更看重基本面与热度');
  if(fee!=null){
    if(fee>20000) add('warn','入场门槛','一手入场费约 '+Math.round(fee).toLocaleString()+' 港元（>2万），单户占用资金大、杠杆成本高');
    else if(fee>10000) add('neutral','入场门槛','一手入场费约 '+Math.round(fee).toLocaleString()+' 港元（1–2万），门槛中等');
    else add('good','入场门槛','一手入场费约 '+Math.round(fee).toLocaleString()+' 港元（<1万），散户参与门槛低');
  } else add('wait','入场门槛','发售价未公布，入场费待定');
  add('neutral','回拨机制', o.mechanism_b?'机制B：公开发售比例固定、不强制回拨，散户货量不随超购放大':'机制A：按超购 15/50/100× 回拨至 30/40/50%，超购越高散户货越多');
  if(o.has_oldshares) add('warn','老股销售','含销售股份（老股东套现），非纯公司募资');
  const icon={good:'✓',warn:'!',neutral:'·',wait:'…'};
  const label={good:'有利',warn:'留意',neutral:'中性',wait:'待披露'};
  const rows=items.map(it=>'<div class="ec-row ec-'+it.tone+'"><span class="ec-badge">'+icon[it.tone]+'</span><div class="ec-body"><div class="ec-k">'+esc(it.k)+'<em>'+label[it.tone]+'</em></div><div class="ec-v">'+esc(it.v)+'</div></div></div>').join('');
  return '<div class="card block"><div class="block-h">市场打新经验对照 <span class="en">PRACTITIONER CHECKLIST</span></div>'+
    '<p class="block-note">综合公开打新框架（大V/券商常用经验：热度与回拨尴尬区、绿鞋护盘、基石占比与名单、保荐人层级、入场费），对该股数据逐条核对。<b>这是经验视角的旁注，不改变成色分</b>；成色分仍以八维加权为准。</p>'+
    '<div class="ec-grid">'+rows+'</div></div>';
}

/* 保荐人：独家逐家展示；联席拆成多家、各标层级，评分口径取最高档 */
function sponsorRowHtml(o){
  const raw=o.sponsor||'';
  if(!raw) return row('保薦人','公告封面（待接入）',true);
  const list=splitSponsors(raw);
  if(list.length<=1){
    const t=tierOf(raw);
    return '<div class="dl-row sp-row"><span class="dl-k">保薦人 · 獨家</span><span class="dl-v"><span class="sp-chip t-'+({'一线':'1','二线':'2','中小':'3'}[t]||'3')+'">'+esc(raw.replace(/[（(](?:獨家|独家)[)）]\s*$/,''))+'<i>'+t+'</i></span></span></div>';
  }
  const tiers=list.map(tierOf);
  const rank={'一线':1,'二线':2,'中小':3};
  const top=tiers.reduce((a,b)=>rank[a]<rank[b]?a:b);
  const chips=list.map((nm,i)=>{
    const t=tiers[i];
    return '<span class="sp-chip t-'+({'一线':'1','二线':'2','中小':'3'}[t]||'3')+'">'+esc(nm)+'<i>'+t+'</i></span>';
  }).join('');
  return '<div class="dl-row sp-row"><span class="dl-k">保薦人 · 聯席 '+list.length+' 家</span><span class="dl-v"><span class="sp-list">'+chips+'</span><span class="sp-cap">各標層級；評分按「聯席取最高檔」記為 <b>'+top+'</b></span></span></div>';
}

/* ================= 做盘 / 炒作信号面板 ================= */
/* 结构性风险特征：全部取自该股公告/配发结果已有字段，逐条可核实，不作任何“庄家”认定。
   依据香港证监会股权高度集中警示的共性特征与公开打新经验：
   小盘、低公开发售占比、含老股套现、极端超购/暗盘爆炒、中小保荐人 + 无绿鞋。 */
function splitSponsors(sp){
  if(!sp) return [];
  return String(sp)
    .replace(/[（(](?:獨家|独家|聯席|联席)[)）]\s*$/,'')
    .split(/[、，,；;]|(?:聯席|联席)/).map(x=>x.trim())
    .map(x=>x.replace(/[（(](?:獨家|独家|聯席|联席)[)）]\s*$/,'').trim())
    .map(x=>x.replace(/^[（(]\s*/,'').replace(/\s*[)）]$/,'').trim())
    .filter(x=>x&&!/^[（()）]+$/.test(x));
}
function structuralSignals(s){
  const o=(s&&s.offer)||{}, r=(s&&s.result)||{}, out=[];
  const funds=s&&s.funds_hkd;
  const hkRatio=o.hk_ratio!=null?o.hk_ratio:10;
  const over=r.hk_oversub!=null?r.hk_oversub:((s.margin&&s.margin.times!=null)?s.margin.times:null);
  const sponsors=splitSponsors(o.sponsor);
  const smallSp=sponsors.length?sponsors.filter(x=>tierOf(x)==='中小'):[];
  // 1 小盘（募资额，上限口径）
  if(funds!=null){
    if(funds<2e8) out.push({level:'mid',kind:'小盘易控盘',text:'全球发售募资上限仅 '+(funds/1e8).toFixed(2)+' 亿港元，属于微型新股，少量资金即可显著影响股价（香港证监会警示标的多为 10 亿市值以下小盘）。',src:'招股书·发售股数与发售价'});
    else if(funds<5e8) out.push({level:'low',kind:'盘子偏小',text:'全球发售募资上限 '+(funds/1e8).toFixed(2)+' 亿港元，盘子偏小，流动性与波动需留意。',src:'招股书·发售股数与发售价'});
  }
  // 2 公开发售占比低
  if(hkRatio!=null && hkRatio<=5){
    out.push({level:'mid',kind:'散户货少',text:'香港公开发售初始占比仅 '+hkRatio+'%，散户可获筹码少、筹码更集中，上市初期易被少量资金拉动；机制B不设强制回拨时该比例固定。',src:'招股书·发售结构'+(o.mechanism_b?'（机制B不回拨）':'')});
  }
  // 3 含老股销售（套现）
  if(o.has_oldshares){
    out.push({level:'mid',kind:'老股套现',text:'发售含销售股份（老股东套现），并非全部为公司募资，早期股东有离场动机，需关注其锁定期安排。',src:'招股书·发售股份类别'});
  }
  // 4 极端超购
  if(over!=null){
    if(over>=1000) out.push({level:'low',kind:'情绪过热',text:(r.hk_oversub!=null?'最终公开发售超购':'招股期孖展超购')+'约 '+Math.round(over)+'×，认购极度拥挤，一手中签率被压低、暗盘易现爆炒后回落。',src:r.hk_oversub!=null?'配发结果':'华富财经《新股情報》孖展'});
    else if(over<1) out.push({level:'low',kind:'认购不足额',text:(r.hk_oversub!=null?'最终公开发售超购':'招股期孖展超购')+'不足 1×（约 '+over.toFixed(2)+'×），需求清淡，需依赖国际配售与稳价支撑。',src:r.hk_oversub!=null?'配发结果':'华富财经《新股情報》孖展'});
  }
  // 5 中小保荐人且无绿鞋
  if(smallSp.length===sponsors.length && sponsors.length>0 && !o.greenshoe){
    out.push({level:'low',kind:'无护盘缓冲',text:'保荐人「'+smallSp.join('、')+'」不在头部名单，且未设超额配股权（绿鞋），破发时缺少承销商稳价缓冲，波动可能更大。',src:'招股书·参与各方 + 超额配股权'});
  }
  // 6 暗盘异常爆炒（来自已录入暗盘）
  try{
    const gi=(GREY&&GREY.items||[]).find(x=>(x.code||'').replace('.HK','')===s.code);
    if(gi){
      const chg=[gi.phillip_chg,gi.futu_chg].filter(v=>v!=null);
      if(chg.length){
        const mx=Math.max.apply(null,chg.map(Number));
        if(Math.abs(mx)>=80) out.push({level:'mid',kind:'暗盘异动',text:'暗盘相对发行价波动达 '+mx.toFixed(0)+'%，属极端异动；暗盘暴涨后首日高位回落风险高，需防追高。',src:'辉立/富途暗盘报价'});
      }
    }
  }catch(e){}
  return out;
}
function playbookTips(rec) {
  var o = rec.offer || {}, r = rec.result || {}, tips = [];
  var funds = rec.funds_hkd || 0;
  var hkRatio = (o.hk_ratio != null ? o.hk_ratio : 10);
  var over = (r.hk_oversub != null) ? r.hk_oversub : ((rec.margin && rec.margin.times != null) ? rec.margin.times : null);
  var csPct = (o.cs_ratio_pct != null) ? o.cs_ratio_pct : (o.cornerstone ? (o.cs_ratio_pct||0) : 0);
  var lot = o.lot || 0, fee = o.entry_fee || 0;
  var overLabel = r.hk_oversub != null ? '最终公开发售超购' : '招股期孖展超购';

  // 1 机制B + 低公配：筹码集中、散户无回拨制衡（全包盘套路的制度土壤）
  if (o.mechanism_b && hkRatio <= 10) {
    tips.push({tag:'机制B锁筹', level:'warn',
      title:'机制B公开发售仅 ' + hkRatio + '% 且不设强制回拨，国际配售方掌握约 ' + (100-hkRatio) + '% 筹码',
      why:'公开报道的“全包盘”收割，正是利用机制B下限10%、不回拨的规则，由少数账户把持绝大多数筹码，散户难以用申购量制衡；上市后若货源归边，少量资金即可拉抬或砸盘。',
      guard:'看配发结果里的“认购人数/甲组乙组分布”与上市后首周成交额；成交额极小而涨幅巨大的，警惕拉高出货，不追高。'});
  }
  // 2 微型盘
  if (funds && funds < 3e8) {
    tips.push({tag:'微型盘', level:'warn',
      title:'本次募资上限约 ' + (funds/1e8).toFixed(2) + ' 亿港元，属微型新股',
      why:'香港证监会年内点名“股权高度集中”的17家公司，普遍是数亿市值、日成交极小的小盘，小资金就能撬动暴涨暴跌（如新吉奥房车被点名后四个交易日跌近40%）。',
      guard:'盘子越小越要控仓；只现金一手、不上孖展杠杆，暗盘/首日冲高即兑现，不留过夜。'});
  }
  // 3 无绿鞋 + 无基石：无护盘缓冲
  if (!o.greenshoe && !(o.cornerstone || csPct > 0)) {
    tips.push({tag:'无护栏', level:'warn',
      title:'无绿鞋（超额配股权）且无基石投资者',
      why:'破发时没有承销商稳价托盘，也没有基石锁仓减少流通盘；情绪一旦逆转缺少承接，首日常见高开低走。无锚状态下，最终超购倍数几乎是唯一的方向先行指标。',
      guard:'重点盯最终超购：显著不足额(<1×)或过热(>500×)都需谨慎；不重仓、不做孖展。'});
  }
  // 4 极端超购：情绪过热 / 拥挤
  if (over != null && over >= 300) {
    tips.push({tag:'情绪过热', level:'warn',
      title:overLabel + '约 ' + Math.round(over) + '×，认购极度拥挤',
      why:'万倍级超购是2026年狂热期标志，一手中签率被压到极低，中签者倾向暗盘抢跑，易现“暗盘爆炒、首日回落”。热度越高，押对的赔率反而下降。',
      guard:'用一手现金参与“彩票”，暗盘涨幅>30%兑现一半、>50%兑现大半，不把情绪当基本面。'});
  } else if (over != null && over < 1) {
    tips.push({tag:'认购不足', level:'warn',
      title:overLabel + '不足 1×（约 ' + Number(over).toFixed(2) + '×），认购未足额',
      why:'散户与机构需求清淡时，定价与上市初期表现更依赖国际配售与稳价人；若再叠加无绿鞋，破发概率上升。',
      guard:'不足额票原则上回避，除非基石/稳价人/保荐人组合特别强且估值明显便宜。'});
  } else if (over != null && over >= 15 && over < 100) {
    tips.push({tag:'回拨尴尬区', level:'note',
      title:overLabel + '约 ' + Math.round(over) + '×，落在约 15–100× 的“回拨尴尬区”',
      why:'机制A下这一区间通常触发回拨、公开发售占比上升，货多了但情绪又没到狂热，首日反而容易“高不成低不就”；是打新经验里胜率不稳定的区间。',
      guard:'结合基石成色与保荐人层级判断，不宜只因“有几十倍超购”就重仓。'});
  }
  // 5 老股套现
  if (o.has_oldshares) {
    tips.push({tag:'老股套现', level:'warn',
      title:'发售含销售股份（老股东卖旧股套现）',
      why:'并非全部募资进公司，老股东借上市离场意味着其对短期估值的判断偏谨慎；若叠加低公配，流通盘结构更需警惕。',
      guard:'看清楚旧股股东身份与锁定期；财务投资人/PE 集中退出的，别在暗盘追高。'});
  }
  // 6 大V“内部国配/兜底/分成”杀猪盘（恒常风险提示，不针对个股下定论）
  tips.push({tag:'防杀猪盘', level:'warn',
    title:'警惕“能拿内部国配份额 / 保本兜底 / 翻倍分成”的大V收费荐新',
    why:'公开案例（ZD Group、B类医药股等）显示，套路是：用“内部份额+兜底协议+赚了分成”诱导入金，暗盘破发后安抚“有护盘资金”，掩护庄家先出货；微信群/QQ群为封闭生态，无法核实。',
    guard:'正规公开发售人人可在券商App申购，不存在“付费才能拿到的散户份额”；凡承诺兜底、拉群带单、收益分成的，一律视为高风险，不转账、不签代持。'});
  // 7 入通拉高出货（针对临近门槛/小市值）
  if (funds && funds < 1.2e9) {
    tips.push({tag:'入通套路', level:'note',
      title:'警惕“冲刺入港股通后高位派发”的次新股剧本',
      why:'做盘团队常先拉升股价做高市值冲刺纳入港股通，再借南向资金接盘时出货；妖股往往在入通前后见顶，点名后迅速“打回原形”。',
      guard:'对“为入通而急涨”的次新股不追高；入通是流动性事件、不是基本面背书。'});
  }
  // 8 相对安全垫（正向提示，避免只吓唬人）
  var good = [];
  if (o.greenshoe) good.push('有绿鞋稳价');
  if (csPct >= 25) good.push('基石占比约' + Math.round(csPct) + '%');
  if ((o.cornerstone_names||[]).length) good.push('已引入基石(' + o.cornerstone_names.length + '家)');
  if (fee && fee <= 5000) good.push('入场费约' + fee.toLocaleString() + '港元、现金一手门槛低');
  if (good.length) {
    tips.push({tag:'相对安全垫', level:'good',
      title:'这只票相对有缓冲的地方：' + good.slice(0,3).join('、'),
      why:'绿鞋提供破发时的稳价买入，基石锁定部分流通盘并背书，低入场费让你能用亏得起的钱参与——但这些只降低短期波动，不保证不破发。',
      guard:'安全垫决定“能不能小仓位试”，最终仍以定价、超购与基本面为准，首日兑现为主。'});
  }
  return tips;
}
function discussLinks(s){
  if(!s) return '';
  const nm=(s.name||'').replace(/[-－](B|P|W|S)$/,'').trim();
  const enc=encodeURIComponent, code=(s.code||'').replace(/\D/g,'');
  const link=(label,href,tip)=>'<a class="dsc-link" target="_blank" rel="noopener" href="'+href+'">'+label+'<small>'+tip+'</small></a>';
  const items=''+
    link('东方财富股吧','https://guba.eastmoney.com/list,'+code+'.html','散户讨论')+
    link('雪球','https://xueqiu.com/k?q='+enc(nm),'社区观点')+
    link('小红书','https://www.xiaohongshu.com/search_result?keyword='+enc(nm+' 打新'),'博主实测')+
    link('微博','https://s.weibo.com/weibo?q='+enc(nm+' 打新'),'实时热议')+
    link('淘股吧','https://www.tgb.cn/search?keyword='+enc(nm),'论坛帖')+
    link('富途牛牛圈','https://www.futunn.com/hk/search?keyword='+enc(nm),'社区');

  // —— 公开讨论 Top5：真实帖子，按相关度+时效取前 5 ——
  const disc=(s.discussions||[]).slice(0,5);
  const chColor={'股吧':'#e8743b','财经号':'#2f6fed','华富':'#0a8a8a','热议':'#d9534f'};
  let topHtml='';
  if(disc.length){
    topHtml='<div class="dsc-top-h">公开讨论 · 相关度 Top'+disc.length+' <span>来自股吧 / 财经号 / 华富稿，按相关度与时效排序，点击标题核实原文</span></div>'+
      '<ol class="dsc-top">'+disc.map(function(d){
        const ch=d.ch||'讨论';
        const dot=chColor[ch]||'#2f6fed';
        const title=esc(d.title||'');
        const sub=(d.intro?esc(d.intro):'');
        const inner='<div class="dt-row"><span class="dt-ch" style="color:'+dot+';border-color:'+dot+'33;background:'+dot+'14">'+esc(ch)+'</span>'+
          '<span class="dt-title">'+title+'</span></div>'+
          (sub?'<div class="dt-intro">'+sub+'</div>':'')+
          '<div class="dt-meta"><span class="dt-src">'+esc(d.source||'')+'</span>'+(d.date?'<span class="dt-date">'+esc(d.date)+'</span>':'')+'</div>';
        return '<li>'+(d.url?('<a class="dt-link" target="_blank" rel="noopener" href="'+esc(d.url)+'">'+inner+'</a>'):inner)+'</li>';
      }).join('')+'</ol>';
  }else{
    topHtml='<div class="dsc-top-h">公开讨论 · Top5 <span>本只暂未抓到合规的近期公开讨论，下方入口可直达各平台检索（微信/QQ 封闭群无法采集）</span></div>';
  }

  // —— 打新套路 / 做盘逻辑拆解：优先用数据里预算好的，缺失时前端实时按规则计算 ——
  const tips=(s.playbook&&s.playbook.length)?s.playbook:(typeof playbookTips==='function'?playbookTips(s):[]);
  const lvMap={warn:['风险','pb-warn'],note:['留意','pb-note'],good:['安全垫','pb-good']};
  let pbHtml='';
  if(tips.length){
    pbHtml='<div class="pb-h">打新套路与做盘逻辑 · 个股提示 <span>结合公开监管案例与大V经验，按该股招股数据自动匹配</span></div>'+
      '<div class="pb-list">'+tips.map(function(t){
        const lv=lvMap[t.level]||lvMap.note;
        return '<details class="pb-item '+lv[1]+'"><summary>'+
          '<span class="pb-tag">'+esc(t.tag)+'</span>'+
          '<span class="pb-title">'+esc(t.title)+'</span>'+
          '<span class="pb-badge">'+lv[0]+'</span></summary>'+
          '<div class="pb-body"><div class="pb-why"><b>背后逻辑：</b>'+esc(t.why)+'</div>'+
          (t.guard?'<div class="pb-guard"><b>怎么防：</b>'+esc(t.guard)+'</div>':'')+'</div></details>';
      }).join('')+'</div>';
  }

  return '<div class="dsc-box"><div class="dsc-h">市场讨论与做盘逻辑 <span class="en">COMMUNITY &amp; PLAYBOOK</span></div>'+
    '<span class="dsc-note">聚合公开渠道（股吧 / 财经号 / 雪球 / 华富等）的真实讨论，按相关度取 <b>Top 5</b>，并结合监管案例与大V打新经验，逐条拆解这只票对应的<b>做盘套路与防范要点</b>；内容仅供参考、不作“庄家”认定与投资建议。<b>微信群、QQ 群为封闭生态，无法自动采集</b>。</span>'+
    topHtml+pbHtml+
    '<div class="dsc-more-h">更多平台自行检索</div><div class="dsc-links">'+items+'</div></div>';
}
function signalBody(s){
  const g=s&&s.signals;
  const struct=structuralSignals(s);
  const ext=(g&&g.items)||[];
  if(!struct.length && !ext.length){
    return '<div class="sig-empty">未发现明显做盘 / 炒作信号 —— 官方股权集中警示、暗盘爆炒、小盘低公配、老股套现等特征均未命中该标的。</div>'+discussLinks(s);
  }
  const fmap={high:['高','sig-high'],mid:['中','sig-mid'],low:['低','sig-low']};
  const f=fmap[(g&&g.flag)||'low']||['低','sig-low'];
  const nHigh=struct.filter(x=>x.level==='high').length+ext.filter(x=>x.level==='high').length;
  const nMid=struct.filter(x=>x.level==='mid').length+ext.filter(x=>x.level==='mid').length;
  const riskLvl=nHigh?'偏高':(nMid>=2?'中等':(struct.length||ext.length?'偏低':'—'));
  const head='<div class="sig-head"><span class="sig-flag '+(nHigh?'sig-high':(nMid>=2?'sig-mid':'sig-low'))+'">结构风险 '+riskLvl+'</span>'+
    '<span class="sig-count">'+struct.length+' 条结构特征'+(ext.length?' · '+ext.length+' 条公开信号':'')+'</span></div>';
  const sCard=struct.length?('<div class="sig-group"><div class="sig-g-h">结构性风险特征 <span>据该股公告/配发数据自动识别，逐条可核实</span></div>'+
    struct.map(function(it){
      const lv=fmap[it.level]||fmap.low;
      return '<div class="sig-item '+lv[1]+'">'+
        '<div class="si-top"><span class="si-tag">'+esc(it.kind)+'</span><span class="si-lv">'+lv[0]+'</span></div>'+
        '<div class="si-txt">'+esc(it.text)+'</div>'+
        '<span class="si-src">依据：'+esc(it.src)+'</span></div>';
    }).join('')+'</div>'):'';
  const tmap={official:'港交所官方警示',concentration:'港交所官方警示',hype:'暗盘/炒作',rumor:'公开提及',sponsor:'保荐人历史',buzz:'股吧/财经号舆情'};
  const eCard=ext.length?('<div class="sig-group"><div class="sig-g-h">公开可溯源信号 <span>命中官方/媒体/股吧，点击链接核实</span></div>'+
    ext.map(function(it){
      const lv=fmap[it.level]||fmap.low;
      const tag=tmap[it.type]||esc(it.type||'信号');
      return '<div class="sig-item '+lv[1]+'">'+
        '<div class="si-top"><span class="si-tag">'+tag+'</span><span class="si-lv">'+lv[0]+'</span></div>'+
        '<div class="si-txt">'+esc(it.text||'')+'</div>'+
        (it.url?'<a class="si-src" target="_blank" rel="noopener" href="'+esc(it.url)+'">来源：'+esc(it.source||'')+' ↗</a>'
              :'<span class="si-src">来源：'+esc(it.source||'')+'</span>')+
      '</div>';
    }).join('')+'</div>'):'';
  return '<div class="sig-box">'+head+sCard+eCard+
    '<div class="sig-disclaimer">以上为基于公开资料的<b>风险特征提示，不构成对任何主体的“庄家/做盘”认定，亦不构成投资建议</b>；股权高度集中以香港证监会正式警示为准，请结合招股章程自行核实。</div>'+
    '</div>'+discussLinks(s);
}

/* ================= 中签率预测 ================= */
const PRESET_M=[100,500,2300];
let curM=PRESET_M.slice();
let useClaw=true;

/* 切换标的时，把该股“最新可核实需求”带入中签率三档：
   已公布配发结果 -> 最终公开发售超购；招股中且孖展足额 -> 实时孖展；
   招股中孖展不足额(<1×) -> 按 1× 冷场处理；完全无数据 -> 中性 100× */
function realDemandOf(s){
  if(!s) return null;
  const r=s.result||{};
  if(r.hk_oversub!=null && r.hk_oversub>0) return {m:r.hk_oversub,kind:'最终公开超购'};
  const mt=(s.margin&&s.margin.times!=null)?s.margin.times:null;
  if(mt!=null && mt>=1) return {m:mt,kind:'实时孖展超购'};
  return null;
}
function applyRealMargin(s){
  const d=realDemandOf(s);
  if(d){
    const mt=Math.max(1,Math.round(d.m));
    curM=[Math.max(1,Math.round(mt/4)),mt,Math.round(mt*2)];
  }else{
    curM=PRESET_M.slice();
  }
}

function renderLottery(){
  const s=cur; if(!s){document.getElementById('lottery').innerHTML='';return;}
  const o=s.offer||{}, r=s.result||{};
  const {tiers,entry,L}=buildTiers(o);
  const hkRatio0=o.hk_ratio||10;
  const isB=!!o.mechanism_b;
  const claw = useClaw && !isB;

  /* 顶部摘要卡：第②栏锚定该股最新可核实需求（最终超购优先） */
  const demand=realDemandOf(s);
  const mFocus=curM[1]||curM[0];
  const Meff=effectiveMultiple(mFocus,hkRatio0,claw);
  const p1=firstHandRate(Meff,L);
  const rng1=firstHandRange(Meff,L);
  const aHands=tiers.find(t=>t.tag==='甲尾')||tiers.filter(t=>t.group==='甲').pop();
  const pA=aHands?Math.min(100,p1*advantageRatio(aHands.hands)):null;
  const sumCards=
    '<div class="ls-card"><div class="k">公開發售初始貨量</div><div class="v">'+(L?L.toLocaleString():'—')+'<small> 手</small></div><div class="s">'+(o.hk_shares?o.hk_shares.toLocaleString()+' 股 / '+(o.lot||'—')+' 股每手':'—')+'</div></div>'+
    '<div class="ls-card"><div class="k">情景倍數（第 2 欄）</div><div class="v">'+mFocus.toLocaleString()+'<small> ×</small></div><div class="s">'+(claw?'已計機制A回撥，等效 '+Meff.toFixed(0)+'×':'機制B 不回撥，等效 '+Meff.toFixed(0)+'×')+'</div></div>'+
    '<div class="ls-card"><div class="k">一手中籤率（預測）</div><div class="v" style="color:'+(p1>=50?'var(--green)':p1>=10?'var(--gold)':'var(--pos)')+'">'+p1.toFixed(1)+'<small> %</small></div><div class="s">區間 '+(rng1?rng1[0].toFixed(1)+'–'+rng1[1].toFixed(1)+'%':'—')+' · 申購 1 手</div></div>'+
    '<div class="ls-card"><div class="k">甲尾中籤率（預測）</div><div class="v" style="color:'+(pA>=99?'var(--green)':pA>=30?'var(--gold)':'var(--pos)')+'">'+(pA==null?'—':pA.toFixed(1))+'<small> %</small></div><div class="s">'+(aHands?aHands.hands.toLocaleString()+' 手、約 '+fmtCap(aHands.hands*entry):'—')+'</div></div>';

  /* 控制条 */
  const realM=demand?Math.max(1,Math.round(demand.m)):null;
  const realKind=demand?demand.kind:'';
  let presetList=[50,100,500,1000,2300,4500];
  if(realM&&presetList.indexOf(realM)<0){presetList.push(realM);presetList.sort((a,b)=>a-b);}
  let presetBtns=presetList.map(m=>
    '<button class="lc-preset'+(m===realM?' real':'')+'" data-m="'+m+'" aria-pressed="'+(curM.includes(m))+'">'+m+'×'+(m===realM?' ★':'')+'</button>').join('');
  const ctrl=
    '<div class="lot-controls">'+
      '<div class="lc-group"><label>倍數①</label><input type="number" min="1" step="1" data-col="0" value="'+curM[0]+'"></div>'+
      '<div class="lc-group"><label>倍數②</label><input type="number" min="1" step="1" data-col="1" value="'+curM[1]+'"></div>'+
      '<div class="lc-group"><label>倍數③</label><input type="number" min="1" step="1" data-col="2" value="'+curM[2]+'"></div>'+
      '<div class="lc-presets">'+presetBtns+'</div>'+
      '<label class="lc-switch"><span class="switch"><input type="checkbox" id="clawSwitch" '+(claw?'checked':'')+(isB?' disabled':'')+'><span class="sl"></span></span>機制A 回撥</label>'+
    '</div>';

  /* 表头三档倍数 */
  const cols=curM.map(m=>{
    const e=effectiveMultiple(m,hkRatio0,claw);
    return {m, e};
  });
  let head='<tr><th>申購手數</th>'+cols.map(c=>'<th>認購倍數<br><span style="font-family:var(--mono)">'+c.m.toLocaleString()+'×</span></th>').join('')+'</tr>';

  /* 表体，按甲/乙分组 */
  let body='';
  let lastGroup=null;
  tiers.forEach(t=>{
    if(t.group!==lastGroup){
      body+='<tr class="group-head"><td colspan="'+(cols.length+1)+'">'+(t.group==='甲'?'甲組（申購總額 ≤ 500 萬港元）':'乙組（申購總額 > 500 萬港元）')+'</td></tr>';
      lastGroup=t.group;
    }
    let cells=cols.map(c=>{
      const p=Math.min(100, firstHandRate(c.e,L)*advantageRatio(t.hands));
      const expH=expectedHands(t.hands,c.e,L);
      const sat=p>=99.5;
      const expTxt = sat? '期望 ≈'+expH.toFixed(1)+' 手' : (expH>=0.05?'期望 '+expH.toFixed(2)+' 手':'期望 <0.05 手');
      return '<td><span class="cell'+(sat?' sat':'')+'" style="'+(sat?'':cellStyle(p,false))+'"><span class="p">'+(sat?'100%':p.toFixed(1)+'%')+'</span><span class="e">'+expTxt+'</span></span></td>';
    }).join('');
    const cap=t.hands*entry;
    body+='<tr><td><div class="lot-apply"><span class="hand">'+t.hands.toLocaleString()+' 手</span>'+
      '<span class="grp">'+(t.tag||'')+' · 約 '+fmtCap(cap)+'</span></div></td>'+cells+'</tr>';
  });

  /* 同档实配锚点：取与当前情景等效倍数最接近的历史真实样本 */
  const anchors=[
    {n:'登临科技-P',x:2.11,L:12250,p:100},{n:'宏芯宇',x:2.37,L:14718,p:100},{n:'国星宇航',x:3.43,L:30121,p:60},
    {n:'芯德半导体',x:9.84,L:21313,p:80},{n:'一微科技',x:13.95,L:14338,p:50},{n:'袁记食品',x:22.56,L:16313,p:10},
    {n:'远信储能',x:1388.75,L:11509,p:5},{n:'新荷花',x:2190.99,L:13035,p:2},{n:'微亿智造',x:2543.07,L:37276,p:10},
    {n:'贝斯特材',x:2869.46,L:8000,p:1},{n:'先通医药-B',x:5228.77,L:13122,p:1.5}
  ];
  const mEffFocus=effectiveMultiple(mFocus,hkRatio0,claw);
  let bestA=anchors[0],bestD=1e18;
  anchors.forEach(a=>{const d=Math.abs(Math.log10(a.x)-Math.log10(Math.max(1,mEffFocus)));if(d<bestD){bestD=d;bestA=a;}});

  const foot=
    '<div class="lot-foot">'+
      '<b>口徑：</b>一手中籤率按「最終超購倍數分檔 + 公開發售初始手數修正」模型估計，並以近期 11 隻真實新股的<b>實際配發結果標定</b>（冷溫區 MAE ≈ 6 個百分點、超熱區 ≈ 2–3 個百分點）。'+
      '同檔實錨：<b>'+bestA.n+'</b>（超購 '+bestA.x.toLocaleString()+'×、公開 '+bestA.L.toLocaleString()+' 手、實際一手中籤率 '+bestA.p+'%）。'+
      '區間反映同一倍數下配售手數與申請分佈的差異；多檔中籤率隨申購手數邊際遞增，依紅鞋原則「優先保證一手、餘股按比例分配」。'+
      (isB?'<br><b>機制B：</b>公開發售比例固定不強制回撥，回撥開關已自動關閉。':'<br><b>回撥：</b>開啟後按機制A規則（15–50×→30%、50–100×→40%、≥100×→50%）放大公開發售貨量，等效擁擠度下降、中籤率提高。')+
      '<br><b>資金：</b>各檔資金按招股價上限、未計融證利息與手續費估算，實際以券商為準。模型為情景估計，<b style="color:var(--pos)">不代表實際中籤結果，亦不構成投資建議</b>。'+
    '</div>';

  document.getElementById('lottery').innerHTML=
    '<div class="lot-summary">'+sumCards+'</div>'+ctrl+
    '<div class="lot-table-wrap"><table class="lot"><thead>'+head+'</thead><tbody>'+body+'</tbody></table></div>'+foot;

  /* 绑定交互 */
  document.querySelectorAll('#lottery .lc-group input').forEach(inp=>inp.addEventListener('input',()=>{
    const v=Math.max(1,Math.round(Number(inp.value)||1));
    curM[Number(inp.dataset.col)]=v;
    renderLottery();
  }));
  document.querySelectorAll('#lottery .lc-preset').forEach(b=>b.addEventListener('click',()=>{
    const m=Number(b.dataset.m);
    /* 把当前最小的一档替换为所选倍数（若已存在则不动），保持三档升序 */
    if(!curM.includes(m)){
      curM[0]=m; curM.sort((a,b)=>a-b);
    }
    renderLottery();
  }));
  const cb2=document.getElementById('clawSwitch');
  if(cb2) cb2.addEventListener('change',()=>{useClaw=cb2.checked;renderLottery();});
}

/* ================= 打新情景模拟器 ================= */
/* 复刻引擎分档，用于按滑块值重算热度/资金两维与拥挤扣分 */
function rep0(n){ let s=''; for(let i=0;i<n;i++) s+='0'; return s; }
/* 与内核 ipo_core.roundLikePy 一致的 half-to-even 舍入，保证「默认值预演」= 主评分 */
function roundLikePy(value, nd){
  if(nd==null) nd=0;
  if(!isFinite(value)) return value;
  const neg=value<0, x=neg?-value:value;
  let s=x.toPrecision(21), mant=s, exp=0; const ei=s.indexOf('e');
  if(ei>=0){ exp=+s.slice(ei+1); mant=s.slice(0,ei); }
  if(mant.charAt(0)==='-') mant=mant.slice(1);
  const dot=mant.indexOf('.');
  if(dot>=0){ mant=mant.replace('.',''); exp-=(mant.length-dot); }
  const k=mant.length+(exp+nd);
  let intDigits, frac;
  if(k<=0){ intDigits='0'; frac=rep0(-k)+mant; }
  else if(k>=mant.length){ intDigits=mant+rep0(k-mant.length); frac=''; }
  else { intDigits=mant.slice(0,k); frac=mant.slice(k); }
  let keep=BigInt(intDigits);
  const d0=frac?frac.charCodeAt(0)-48:0, rest=frac.slice(1);
  const hasTail=/[1-9]/.test(rest);
  if(d0>5||(d0===5&&hasTail)) keep+=1n;
  else if(d0===5&&!hasTail&&(keep%2n!==0n)) keep+=1n;
  const res=Number(keep)/Math.pow(10,nd);
  return neg?-res:res;
}
function heatOfSim(x){ if(x>1000)return 98; if(x>300)return 92; if(x>100)return 85; if(x>50)return 77; if(x>15)return 67; if(x>5)return 56; if(x>=1)return 46; return 36; }
function fundOfSim(n){ if(n<=1)return 92; if(n===2)return 80; if(n===3)return 68; if(n===4)return 58; return 46; }
function crowdPenSim(x, fee, n, wRange){
  let pen=0;
  if(x>2000)pen+=14; else if(x>1000)pen+=11; else if(x>500)pen+=8; else if(x>200)pen+=5; else if(x>100)pen+=3;
  if(fee>20000)pen+=6; else if(fee>10000)pen+=3;
  if(n>=5)pen+=5; else if(n>=4)pen+=3;
  if(wRange>0.20)pen+=3;
  return Math.min(pen,30);
}
function lightOfSim(total,entry,pen){
  if(pen>=8) return '过热慎打';
  if(entry>=60&&total>=60) return '积极可打';
  if(entry>=55) return '可打';
  if(entry>=48) return '观望';
  return '回避';
}
let SIM=null;
function simCalc(){
  const s=cur; if(!s) return null;
  const o=s.offer||{}, r=s.result||{};
  const lot=o.lot||100, cap=o.price_cap||r.final_price||0;
  const fee=lot*cap*ENTRY_FEE_RATE;
  const wRange=(o.price_floor&&cap)?(cap-o.price_floor)/o.price_floor:0;
  const _dem=realDemandOf(s);
  const rowM=Math.max(1,_dem?Math.round(_dem.m):100);
  if(!SIM||SIM.code!==s.code){ SIM={code:s.code, M:rowM, N:(s.concurrent!=null?s.concurrent:1), G:25, m0:rowM, n0:(s.concurrent!=null?s.concurrent:1), demKind:_dem?_dem.kind:'中性默认'}; }
  const sc=Object.assign({},s.scores);
  // 滑块保持默认时沿用该股公告实测热度/资金分，确保「默认预演」与主评分完全一致
  if(SIM.M!==SIM.m0) sc.heat=heatOfSim(SIM.M);
  if(SIM.N!==SIM.n0) sc.funding=fundOfSim(SIM.N);
  const wMap={}; DIMS.forEach(d=>{ wMap[d.key]=Math.round(d.weight*100); });
  let intSum=0; DIMS.forEach(d=>{ intSum+=sc[d.key]*wMap[d.key]; });
  const total=roundLikePy(intSum/100,1);
  const pen=crowdPenSim(SIM.M, fee, SIM.N, wRange);
  const entry=roundLikePy(Math.max(total-pen,0),1);
  const light=lightOfSim(total,entry,pen);
  const hkRatio0=o.hk_ratio||10;
  const claw=!(o.mechanism_b);
  const Meff=effectiveMultiple(SIM.M,hkRatio0,claw);
  const L=(o.hk_shares&&o.lot)?Math.floor(o.hk_shares/o.lot):0;
  const p1=firstHandRate(Meff,L);
  const expPnl=(p1/100)*lot*cap*(SIM.G/100);
  return {total,pen,entry,light,p1,expPnl,fee,lot,cap,Meff,claw};
}
function simOutHtml(c,lg){
  const p1c=c.p1>=50?'#1FA463':c.p1>=10?'#E08A12':'#D4302C';
  const pnl=c.expPnl, pnlTxt=(pnl>=0?'+':'')+pnl.toFixed(1)+' 港元';
  return '<div class="sim-kpis">'+
    '<div class="sim-kpi"><div class="k">成色分（预演）</div><div class="v" style="color:'+tone(c.total)+'">'+c.total.toFixed(1)+'</div><div class="s">八维加权 / 100</div></div>'+
    '<div class="sim-kpi"><div class="k">入场分（预演）</div><div class="v" style="color:'+tone(c.entry)+'">'+c.entry.toFixed(1)+'</div><div class="s">拥挤 −'+c.pen+'</div></div>'+
    '<div class="sim-kpi"><div class="k">一手中签率（预测）</div><div class="v" style="color:'+p1c+'">'+c.p1.toFixed(2)+'<small>%</small></div><div class="s">等效 '+Math.round(c.Meff)+'× · '+(c.claw?'含回拨':'不回拨')+'</div></div>'+
    '<div class="sim-kpi"><div class="k">申购 1 手期望盈亏</div><div class="v" style="color:'+(pnl>=0?'#1FA463':'#D4302C')+'">'+pnlTxt+'</div><div class="s">= 中签率 × 涨幅 × 一手市值</div></div>'+
    '<div class="sim-kpi lamp"><div class="k">入场时机</div><div class="v"><span class="vd" style="color:'+lg.c+';background:'+lg.bg+'">'+esc(c.light)+'</span></div><div class="s">手动预演结果，非当前实测</div></div>'+
  '</div>';
}
function renderSim(){
  const el=document.getElementById('sim'); if(!el) return;
  if(!cur){el.innerHTML='';return;}
  const c=simCalc(); const lg=lightTone(c.light);
  const sl=(key,label,val,min,max,step,unit)=>'<div class="sim-ctl"><div class="sc-top"><span class="sc-l">'+label+'</span><span class="sc-v num" id="sv-'+key+'">'+val+unit+'</span></div>'+
    '<input type="range" class="sc-range" data-key="'+key+'" min="'+min+'" max="'+max+'" step="'+step+'" value="'+val+'"></div>';
  el.innerHTML=
    '<div class="sim-wrap">'+
      '<div class="sim-sliders">'+
        sl('M','认购（孖展）倍数', SIM.M,1,5000,1,'×')+
        sl('N','同期在招新股', SIM.N,1,8,1,' 只')+
        sl('G','首日预期涨幅', SIM.G,-50,150,5,'%')+
        '<div class="sim-tip">滑块只影响「市场热度」「资金档期」两维与拥挤扣分，其余六维沿用该股公告实测值；回拨机制：'+(cur.offer&&cur.offer.mechanism_b?'机制B（不回拨）':'机制A（按超购回拨）')+'。</div>'+
      '</div>'+
      '<div class="sim-out" id="simOut">'+simOutHtml(c,lg)+'</div>'+
    '</div>';
  el.querySelectorAll('.sc-range').forEach(inp=>inp.addEventListener('input',()=>{
    const k=inp.dataset.key, v=Number(inp.value); SIM[k]=v;
    const cc=simCalc(), ll=lightTone(cc.light);
    document.getElementById('sv-'+k).textContent=v+(k==='M'?'×':(k==='N'?' 只':'%'));
    document.getElementById('simOut').innerHTML=simOutHtml(cc,ll);
  }));
}

/* ================= 机会表 ================= */
function renderTabs(){
  const hasActive=STOCKS.some(s=>s.status==='招股中');
  if(mode==='active'&&!hasActive) mode='open';
  document.getElementById('tabs').innerHTML=
    '<button class="tab" data-mode="open" aria-selected="'+(mode==='open')+'">待上市（当期）</button>'+
    '<button class="tab" data-mode="active" aria-selected="'+(mode==='active')+'">仅招股中</button>'+
    '<button class="tab" data-mode="all" aria-selected="'+(mode==='all')+'">全部（含已上市）</button>';
  document.getElementById('tabs').onclick=e=>{
    const b=e.target.closest('.tab');if(!b)return;
    mode=b.dataset.mode;renderTable();
  };
}
function isArchived(s){ return s.status==='已上市'||s.status==='延迟上市'; }
function isOpen(s){ return !isArchived(s); }
function statChip(s){
  const m={'招股中':['st-hot','招股中'],'已截止':['st-mid','已截止'],'已定价':['st-wait','已定价'],'已上市':['st-done','已上市'],'延迟上市':['st-done','延迟上市']};
  const a=m[s]||['st-wait',s||'—'];
  return '<span class="tstat '+a[0]+'">'+a[1]+'</span>';
}
function modeList(){
  if(mode==='active') return STOCKS.filter(s=>s.status==='招股中');
  if(mode==='open') return STOCKS.filter(isOpen);
  return STOCKS;
}
function renderTable(){
  const list=modeList();
  const area=document.getElementById('tblarea');
  document.getElementById('list-note').textContent=mode==='active'
    ?'当前处于招股期内、尚可申购的标的。点任意一行跳转查看评分与中签率预测。'
    :(mode==='open'
      ?'尚未挂牌的当期新股（含招股中、已截止、已定价）；已上市与延迟上市的老票请切到「全部」。点任意一行查看详情。'
      :'近一轮招股窗口内抓取到的全部标的，已上市/延迟上市的沉底并灰显；评分与暗盘表现仅作历史复盘。');
  if(!list.length){area.innerHTML='<div class="empty">当前没有对应状态的新股。</div>';return;}
  let rows='';
  list.forEach(s=>{
    const o=s.offer||{},r=s.result||{};
    const v=verdictOf(s.total);
    const lg=lightTone(s.light||'');
    const px=r.final_price||o.price_cap;
    const range=(o.price_floor&&o.price_cap)?(fmt(o.price_floor)+'–'+fmt(o.price_cap)):fmt(px);
    rows+='<tr data-code="'+s.code+'" class="'+(cur&&cur.code===s.code?'sel':'')+(isArchived(s)?' listed':'')+'">'+
      '<td><div class="tcode">'+s.code+'</div><div class="tname">'+esc(s.name)+'</div></td>'+
      '<td>'+statChip(s.status)+'</td>'+
      '<td class="num">'+range+'</td>'+
      '<td class="num">'+money(s.funds_hkd)+'</td>'+
      '<td class="num">'+md(o.start_date)+' ~ '+md(o.close_date)+'</td>'+
      '<td class="num">'+(r.hk_oversub?r.hk_oversub.toFixed(1)+'×':(s.margin&&s.margin.times!=null?s.margin.times.toFixed(1)+'×*':'—'))+'</td>'+
      '<td><div class="score-cell"><span class="score-num" style="color:'+tone(s.total)+'">'+s.total.toFixed(1)+'</span>'+
        '<span class="score-bar"><i style="width:'+s.total+'%;background:'+tone(s.total)+'"></i></span></div></td>'+
      '<td><div class="score-cell"><span class="score-num" style="color:'+tone(s.entry)+'">'+s.entry.toFixed(1)+'</span>'+
        '<span class="score-bar"><i style="width:'+s.entry+'%;background:'+tone(s.entry)+'"></i></span>'+
        (s.crowd_pen?'<span class="pen-note">−'+s.crowd_pen+'</span>':'')+'</div></td>'+
      '<td><span class="vd" style="color:'+v.c+';background:'+v.bg+'">'+v.t+'</span></td>'+
      '<td><span class="vd" style="color:'+lg.c+';background:'+lg.bg+'">'+esc(s.light||'')+'</span></td>'+
    '</tr>';
  });
  area.innerHTML='<div class="tbl-scroll"><table class="oppo"><thead><tr>'+
    '<th>标的</th><th>状态</th><th>招股价(港元)</th><th>募资(上限)</th><th>招股期</th><th>认购倍数</th><th>成色分</th><th>入场分</th><th>成色建议</th><th>入场时机</th>'+
    '</tr></thead><tbody>'+rows+'</tbody></table></div>';
  area.querySelectorAll('tr[data-code]').forEach(tr=>tr.addEventListener('click',()=>{
    cur=STOCKS.find(x=>x.code===tr.dataset.code);
    applyRealMargin(cur);
    renderStockTabs();renderTable();renderDetail();renderLottery();renderSim();renderHistory();
    document.getElementById('sec-detail').scrollIntoView({behavior:'smooth',block:'start'});
  }));
}

/* ================= 导出 CSV ================= */
function exportCsv(){
  const list=modeList();
  const head=['代码','名称','状态','招股价(港元)','募资上限(亿港元)','招股期','认购倍数','成色分','入场分','拥挤扣分','成色建议','入场时机'];
  const rows=list.map(s=>{
    const o=s.offer||{},r=s.result||{};
    const range=(o.price_floor&&o.price_cap)?(o.price_floor+'-'+o.price_cap):(r.final_price||o.price_cap||'');
    const funds=s.funds_hkd?(s.funds_hkd/1e8).toFixed(2):'';
    const hk=r.hk_oversub?r.hk_oversub:((s.margin&&s.margin.times!=null)?s.margin.times:'');
    return [s.code,s.name,s.status,range,funds,(o.start_date||'')+'~'+(o.close_date||''),hk,s.total,s.entry,s.crowd_pen,s.verdict,s.light];
  });
  const csv=[head].concat(rows).map(r=>r.map(x=>{
    x=String(x==null?'':x);
    return /[",\n]/.test(x)?'"'+x.replace(/"/g,'""')+'"':x;
  }).join(',')).join('\r\n');
  const blob=new Blob(['\ufeff'+csv],{type:'text/csv;charset=utf-8'});
  const a=document.createElement('a'); a.href=URL.createObjectURL(blob);
  a.download='港股打新评分_'+D.generated_at.slice(0,10)+'.csv';
  document.body.appendChild(a); a.click(); document.body.removeChild(a);
  setTimeout(()=>URL.revokeObjectURL(a.href),1500);
}

/* ================= 模型说明 / 手册 / 须知 ================= */
function renderMethod(){
  document.getElementById('mgrid').innerHTML=DIMS.map(d=>
    '<div class="mcard"><div class="mw">权重 '+Math.round(d.weight*100)+'%</div><h3>'+d.name+'</h3><p>'+DIM_DESC[d.key]+'</p></div>').join('');
  document.getElementById('rules-body').innerHTML=M_RULES.map(g=>{const d=DIMS.find(x=>x.name===g.name)||{};return '<div class="mgroup"><div class="mt"><span>'+g.name+'</span><span class="wt">权重 '+Math.round((d.weight||0)*100)+'%</span></div>'+g.subs.map(su=>'<div class="md"><b>'+su[0]+'：</b>'+su[1]+'</div>').join('')+'</div>';}).join('')
    +'<div class="mgroup"><div class="mt"><span>成色分 · 入场分与拥挤度</span><span class="wt">时机判断</span></div>'+DUAL_RULES.map(su=>'<div class="md"><b>'+su[0]+'：</b>'+su[1]+'</div>').join('')+'</div>';
  document.getElementById('lottery-rules').innerHTML=
    '<ul>'+
    '<li><b>红鞋原则</b>：香港公开发售优先保证每名申请人“尽量获配一手”，余下股份再按申购数量比例分配；因此申购越多中签率越高，但一手党的单位资金效率往往最高。</li>'+
    '<li><b>一手中签率</b>：按「最终超购倍数分档 + 公开发售初始手数 L 修正」估计，并用近期 11 只真实新股的<b>实际配发结果</b>标定——冷温区（&lt;15×）红鞋强保底约 50–100%；中温区（15–1000×）随超购由约 50% 快速降至 5%（袁记 22.6×→10%）；超热区（≥1000×）主要看公开盘子大小：<span class="formula">盘子手数 L 越大、同超购下一手越易中</span>，如微亿 2543× / 3.7 万手→10%，而贝斯特 2869× / 8 千手→1%。页面同时给出预测区间，冷温区间宽、超热区间窄。</li>'+
    '<li><b>多档倍率</b>：甲组内边际递减——2 手约 1.41×、5 手 2.24×、10 手 3.16×、20 手 4.47×、50 手 7.07×、100 手 10×、200 手 14.14×、400 手 20×、600 手 24.5×；跨过甲尾进入<b>乙组后余股分配更有利，倍率跳升</b>，800 手约 36.6×、1000 手 40.9×、2000 手 57.8×、2800 手约 68.4×，档间按申购手数对数插值，更大档位按末段斜率外推，最终封顶 100%。</li>'+
    '<li><b>回拨</b>：机制A 在超购 15–50×/50–100×/≥100× 时，公开发售比例回拨至 30%/40%/50%，货量增加会提高中签率；机制B 公开发售比例固定，不强制回拨。</li>'+
    '<li><b>甲、乙组</b>：申购总额 ≤500 万港元为甲组、&gt;500 万为乙组；甲尾、乙头依个股入场费动态计算，顶头槌按公开发售初始货量约一半估算。</li>'+
    '<li><b>边界</b>：模型未纳入券商孖展实际借出、申购户数结构、承销商分配偏好等个体因素，高倍数档为近似估计；真实中签率以发行人配发结果公告为准。</li>'+
    '</ul>';
}
function renderPlaybook(){
  document.getElementById('pgrid').innerHTML=PLAYBOOK.map(p=>
    '<div class="pcard"><h3>'+p[0]+'<span>'+p[1]+'</span></h3><ul>'+
    p[2].map(it=>'<li><b>'+it[0]+'</b>：'+it[1]+'</li>').join('')+'</ul></div>').join('');
  document.getElementById('risk-body').innerHTML=
    '本页新股数据来自香港交易所披露易公开公告，由程序自动抓取与解析；孖展超购倍数与逐家券商借出明细来自华富财经《新股情報》每日孖展稿（口径为“主要券商借出孖展额合计 ÷ 公开发售集资额”，由各券商自行上报，存在口径与时点差异，仅供参考）。可能因公告措辞或版式变化出现个别字段缺失或偏差，请以招股章程与配发结果原文为准。暗盘表现、基石占比明细等第三方数据暂标记为“待接入”，未做臆造。'+
    '<br>综合评分、申购建议与<b>中签率预测均为基于公开信息与历史配售规律的量化/情景参考，不构成任何投资建议，亦不对中签结果作任何保证</b>。新股存在破发、流动性不足与杠杆放大等风险，请结合自身风险承受能力独立决策。';
}
function renderFoot(){
  const _tail = ONLINE
    ? '本页数据由<b>云端流水线每天自动更新</b>，点右上角「更新时间」可查看本期数据时点。'
    : '本页由脚本自动生成，点右上角「刷新数据」按提示更新为最新一期新股';
  document.getElementById('foot').innerHTML='数据更新 '+D.generated_at+' · 数据源：香港交易所披露易「新上市」公告<br>'+_tail;
}

/* ================= 刷新数据：专用浏览器内直连抓取（零安装） ================= */
function showModal(title, bodyHtml){
  document.getElementById('modalTitle').textContent=title;
  document.getElementById('modalBody').innerHTML=bodyHtml;
  var _m=document.querySelector('.modal'); if(_m) _m.classList.remove('wide');
  document.getElementById('modalMask').hidden=false;
}
function closeModal(){document.getElementById('modalMask').hidden=true;}

/* ================= 一键复制本期打新要点（便于直接分享） ================= */
const CN_NUM=['①','②','③','④','⑤','⑥','⑦','⑧','⑨','⑩','⑪','⑫','⑬','⑭','⑮','⑯','⑰','⑱','⑲','⑳'];
function _dstr(d){ return d? String(d).slice(5).replace('-','/'):''; }
function _feeOf(s){
  const o=s.offer||{}, r=s.result||{};
  const px=r.final_price||o.price_cap||o.price_floor;
  return (o.lot&&px)? Math.round(o.lot*px*ENTRY_FEE_RATE):null;
}
/* 倍数格式化：≥10 取整、<10 保留 1 位，避免 0.2× 被四舍五入成 0× */
function _fmtX(t){ return t>=10? String(Math.round(t)) : String(Math.round(t*10)/10); }
/* 把当期每只股的评分、申购建议、关键节点与强弱维度拼成一段纯文本 */
function buildSummaryText(){
  const active=STOCKS.filter(s=>s.status==='招股中');
  const pool=STOCKS.filter(isOpen);
  const L=[];
  L.push('【港股打新 · 本期要点】');
  L.push('数据时点 '+D.generated_at+' ｜ 当期待上市 '+pool.length+' 只（招股中 '+active.length+' 只）');
  L.push('八维加权评分 · 量化参考，不构成投资建议');
  L.push('');
  const sorted=pool.slice().sort((a,b)=>b.total-a.total);
  sorted.forEach((s,i)=>{
    const o=s.offer||{}, m=s.margin||{};
    const v=verdictOf(s.total);
    const nm=CN_NUM[i]||('#'+(i+1));
    L.push(nm+' '+s.name+' '+s.code+' ｜ 成色 '+s.total.toFixed(1)+' · 入场 '+s.entry.toFixed(1)+' ｜ '+v.t+(s.light?(' · '+s.light):''));
    const seg=[];
    const dates=[o.start_date?('招股 '+_dstr(o.start_date)):'', o.close_date?('截止 '+_dstr(o.close_date)):'',
                 o.pricing_date?('定价 '+_dstr(o.pricing_date)):'', o.listing_date?('上市 '+_dstr(o.listing_date)):''].filter(Boolean);
    if(dates.length) seg.push(dates.join(' → '));
    const feeSeg=[]; if(o.lot) feeSeg.push('一手 '+o.lot+' 股'); const fee=_feeOf(s); if(fee) feeSeg.push('入场费≈'+fee.toLocaleString()+' 港元');
    if(feeSeg.length) seg.push(feeSeg.join(' · '));
    if(seg.length) L.push('   '+seg.join(' ｜ '));
    const seg2=[];
    if(m.times!=null && m.times>0) seg2.push('孖展超購≈'+_fmtX(m.times)+'×');
    else if(m.times!=null) seg2.push('孖展未足額');
    else if(s.result&&s.result.hk_oversub) seg2.push('公開認購≈'+_fmtX(s.result.hk_oversub)+'×');
    if(s.concurrent!=null) seg2.push('同期在招 '+s.concurrent+' 只');
    let hi=null,lo=null;
    DIMS.forEach(d=>{ const sc=s.scores[d.key]; if(sc==null) return;
      if(hi===null||sc>hi.sc) hi={n:d.name,sc}; if(lo===null||sc<lo.sc) lo={n:d.name,sc}; });
    if(hi&&lo) seg2.push('强项 '+hi.n+' '+hi.sc+' · 弱项 '+lo.n+' '+lo.sc);
    if(seg2.length) L.push('   '+seg2.join(' ｜ '));
    L.push('');
  });
  L.push('— 由「港股打新评分 · 中签率预测台」自动生成 ｜ 首日涨幅未复权、未扣费 ｜ 仅供参考');
  return L.join('\n');
}
/* 剪贴板：优先异步 API，失败时回退到 execCommand（file:// 或无权限场景） */
function _copyFallback(text){
  try{
    const ta=document.createElement('textarea');
    ta.value=text; ta.setAttribute('readonly','');
    ta.style.position='fixed'; ta.style.left='-9999px'; ta.style.top='0';
    document.body.appendChild(ta); ta.select(); ta.setSelectionRange(0, text.length);
    const ok=document.execCommand('copy'); document.body.removeChild(ta); return !!ok;
  }catch(e){ return false; }
}
async function _writeClipboard(text){
  try{ if(navigator.clipboard&&navigator.clipboard.writeText){ await navigator.clipboard.writeText(text); return true; } }catch(e){}
  return _copyFallback(text);
}
function showSummaryModal(text, ok){
  document.getElementById('modalTitle').textContent= ok? '已复制本期打新要点' : '本期打新要点（请手动复制）';
  var _m=document.querySelector('.modal'); if(_m) _m.classList.add('wide');
  const box=document.getElementById('modalBody');
  box.innerHTML='<div class="copy-status '+(ok?'ok':'warn')+'">'+
      (ok? '已复制到剪贴板，可直接粘贴到社交平台分享。'
          : '当前浏览器未允许自动复制，请点下方文本框全选后手动复制（Ctrl / ⌘ + C）。')+
    '</div>'+
    '<textarea class="copy-box" id="copyBox" readonly spellcheck="false"></textarea>'+
    '<button class="mbtn" id="copyAgain" type="button">再复制一次</button>';
  document.getElementById('modalMask').hidden=false;
  const t=document.getElementById('copyBox');
  t.value=text;
  try{ t.focus(); t.setSelectionRange(0, text.length); }catch(e){}
  const again=document.getElementById('copyAgain');
  again.addEventListener('click',async()=>{
    const o2=await _writeClipboard(text);
    const st=document.querySelector('#modalBody .copy-status');
    if(st){ st.className='copy-status '+(o2?'ok':'warn'); st.textContent= o2?
      '已复制到剪贴板，可直接粘贴到社交平台分享。' :
      '仍未能自动复制，请手动全选文本框内容复制（Ctrl / ⌘ + C）。'; }
    if(o2){ document.getElementById('modalTitle').textContent='已复制本期打新要点';
      if(!again.dataset.done){ again.dataset.done='1'; } }
  });
}
async function copySummary(){
  const text=buildSummaryText();
  const ok=await _writeClipboard(text);
  showSummaryModal(text, ok);
  const btn=document.getElementById('btnCopy');
  if(ok&&btn){ btn.classList.add('flash'); setTimeout(()=>btn.classList.remove('flash'),900); }
}


/* ---- 线上（云端部署）自适应：数据由云端流水线定时更新，页内不再抓取 ---- */
const ONLINE=(location.protocol!=='file:');
function showUpdateInfo(){
  showModal('云端最新更新时间',
    '<div>本页数据由云端流水线<b>每天自动更新</b>，打开即为最新一期，无需手动刷新。</div>'+
    '<div class="mstep"><span class="n">·</span><div>本期数据时间：<b>'+esc(D.generated_at)+'</b></div></div>'+
    '<div class="mstep"><span class="n">·</span><div>云端每天定时抓取港交所披露易公告与实时行情，更新在售新股；每周另做一次近 14 个月历史库重建。</div></div>'+
    '<div style="margin-top:8px;color:var(--ink3);font-size:12px">如需立即更新，可在项目仓库的 Actions 页手动触发一次任务，稍后刷新本页即为最新。</div>');
}
function applyOnlineUI(){
  if(!ONLINE) return;
  const b=document.getElementById('btnRefresh');
  if(!b) return;
  b.innerHTML='<svg viewBox="0 0 24 24" width="15" height="15" aria-hidden="true"><circle cx="12" cy="12" r="9" fill="none" stroke="currentColor" stroke-width="2"/><rect x="11" y="6.5" width="2" height="6" fill="currentColor"/><rect x="11" y="11" width="5" height="2" fill="currentColor"/></svg>更新时间';
  b.title='查看云端最新更新时间';
}


const PROBE_URL='https://www1.hkexnews.hk/search/titleSearchServlet.do?sortDir=0&sortByOptions=DateTime&category=0&market=SEHK&stockId=-1&documentType=-1&t1code=10000&t2Gcode=5&t2code=-2&rowRange=5&lang=ZH';

/* 专用启动器已放开跨域，此刻能真正读到港交所响应；普通浏览器会直接抛错 */
async function probeCors(){
  try{
    const ctrl=new AbortController(); const to=setTimeout(()=>ctrl.abort(),9000);
    const r=await fetch(PROBE_URL,{signal:ctrl.signal}); clearTimeout(to);
    if(!r.ok) return false;
    const t=await r.text();
    return t.indexOf('TITLE')>=0 || t.indexOf('result')>=0;
  }catch(e){ return false; }
}

function loadScript(src){
  return new Promise((res,rej)=>{
    const s=document.createElement('script');
    s.src=src; s.onload=()=>res(); s.onerror=()=>rej(new Error('加载失败 '+src));
    document.head.appendChild(s);
  });
}
/* pdf.js 多源回退：优先 jsdelivr，其次 npmmirror（国内），再次 unpkg；
   三者均含中文 cmaps，保证繁体招股书解析不乱码。 */
const PDFJS_SOURCES=[
  'https://cdn.jsdelivr.net/npm/pdfjs-dist@3.11.174/',
  'https://registry.npmmirror.com/pdfjs-dist/3.11.174/files/',
  'https://unpkg.com/pdfjs-dist@3.11.174/'
];
let PDFJS_BASE=PDFJS_SOURCES[0];
async function ensurePdfJs(){
  if(window.pdfjsLib) return window.pdfjsLib;
  let lastErr=null;
  for(const base of PDFJS_SOURCES){
    try{
      await loadScript(base+'build/pdf.min.js');
      if(window.pdfjsLib){ PDFJS_BASE=base; break; }
    }catch(e){ lastErr=e; }
  }
  if(!window.pdfjsLib) throw new Error('pdf.js 未能加载（已尝试多个 CDN，请检查网络）');
  window.pdfjsLib.GlobalWorkerOptions.workerSrc=PDFJS_BASE+'build/pdf.worker.min.js';
  return window.pdfjsLib;
}
/* 浏览器内用 pdf.js 抽取 PDF 文本（与离线引擎解析口径一致） */
function makePdfText(pdfjs){
  return async function(link){
    const r=await fetch(link);
    if(!r.ok) throw new Error('HTTP '+r.status);
    const buf=await r.arrayBuffer();
    const doc=await pdfjs.getDocument({data:buf,useSystemFonts:true,cMapUrl:PDFJS_BASE+'cmaps/',cMapPacked:true,standardFontDataUrl:PDFJS_BASE+'standard_fonts/'}).promise;
    const out=[];
    for(let p=1;p<=doc.numPages;p++){
      const page=await doc.getPage(p);
      const tc=await page.getTextContent();
      let line='', lastY=null; const parts=[];
      tc.items.forEach(it=>{
        const y=it.transform?it.transform[5]:lastY;
        if(lastY!==null && Math.abs(y-lastY)>2){ parts.push(line); line=''; }
        line+=it.str; lastY=y;
      });
      if(line) parts.push(line);
      out.push(parts.join('\n'));
    }
    return out.join('\n');
  };
}

function progressHtml(logs){
  return '<div>正在后台自动抓取并解析最新一期新股（约 40–90 秒），期间请勿重复点击：</div>'+
    (logs||[]).slice(-10).map(l=>'<div class="mstep"><span class="n">·</span><div>'+esc(l)+'</div></div>').join('');
}
function showLauncherHelp(){
  showModal('刷新数据 · 请用专用启动器打开',
   '<div>当前浏览器不允许网页直接读取港交所接口，无法在页面内抓取。请改用随附的<b>专用启动器</b>双击打开本页，即可在页面内一键刷新（<b>无需安装 Python</b>）：</div>'+
   '<div class="mstep"><span class="n">1</span><div>Windows 双击 <code>启动看板.bat</code>；macOS 双击 <code>启动看板.command</code>。</div></div>'+
   '<div class="mstep"><span class="n">2</span><div>启动器会用一个<b>独立配置的 Chrome</b>打开本页（不影响你日常浏览器的书签、登录与插件）。</div></div>'+
   '<div class="mstep"><span class="n">3</span><div>再点右上角「刷新数据」，全自动更新；约 40–90 秒，失败会自动保留上一期数据。</div></div>'+
   '<div style="margin-top:8px;color:var(--ink3);font-size:12px">当前页面数据时间：<b style="color:var(--ink2)">'+esc(D.generated_at)+'</b>。</div>');
}

async function tryRefresh(){
  if(ONLINE){ showUpdateInfo(); return; }
  const btn=document.getElementById('btnRefresh');
  if(btn.classList.contains('busy')) return;
  btn.classList.add('busy'); btn.disabled=true;
  try{
    if(!(await probeCors())){ showLauncherHelp(); return; }
    if(!window.IPORUNNER) throw new Error('页面未内置抓取引擎（请使用随附的最新版页面）');
    const pdfjs=await ensurePdfJs();
    showModal('刷新数据 · 正在抓取', progressHtml(['正在连接港交所披露易…']));
    const logs=[];
    const spByCode={};
    try{ ((window.__IPO_HIST__&&window.__IPO_HIST__.items)||[]).forEach(function(x){ if(x&&x.code&&x.sp) spByCode[String(x.code).padStart(5,'0')]=x.sp; }); }catch(e){}
    const nd=await IPORUNNER.build({
      days:45, concurrency:6, pdfText:makePdfText(pdfjs), sponsorHistory:{}, sponsorByCode:spByCode,
      onLog:(m)=>{ logs.push(m); const bd=document.getElementById("modalBody"); if(bd) bd.innerHTML=progressHtml(logs); }
    });
    let ngrey=null;
    try{
      if(IPORUNNER.fetchGrey){
        logs.push('正在抓取新股暗盘日程…');
        const bd=document.getElementById('modalBody'); if(bd) bd.innerHTML=progressHtml(logs);
        ngrey=await IPORUNNER.fetchGrey(nd);
        logs.push('暗盘日程已更新：'+(ngrey.items||[]).length+' 只。');
      }
    }catch(e){ logs.push('暗盘日程刷新失败，保留旧数据。'); }
    logs.push('刷新完成，共 '+nd.stocks.length+' 只新股，已更新页面。');
    showModal('刷新完成 · 已更新', progressHtml(logs));
    applyData(nd, ngrey);
    setTimeout(closeModal, 1600);
  }catch(e){
    showModal('刷新未完成 · 已保留原数据',
      '<div>本次刷新失败：<code>'+esc(String((e&&e.message)||e))+'</code></div>'+
      '<div style="margin-top:8px">页面已保留刷新前的数据（'+esc(D.generated_at)+'），可稍后重试。常见原因：网络波动、港交所限流、pdf.js 加载失败。</div>');
  }finally{
    btn.classList.remove('busy'); btn.disabled=false;
  }
}

/* ================= 历史数据：近 14 个月新股样本，按维度统计 ================= */
let HIST = window.__IPO_HIST__ || null;
const SPONSOR_BRANDS = ['中信建投','中金','中信','華泰','摩根士丹利','高盛','瑞銀','摩根大通','摩通','招銀',
  '海通','建銀','國泰君安','光大','廣發','申萬','興證','天風','國信','平安','中銀','工銀','交銀','農銀',
  '東方','招商','星展','大和','野村','麥格理','法巴','巴克萊','花旗','德意志','里昂','滙豐','匯豐','華興',
  '老虎','富途','天澤','黃河','粵商','中泰','國元','華盛','軟庫','第一上海','創陞','華升','博大'];

const BRAND_ALIAS=[['中國國際金融','中金'],['中金','中金'],['中信里昂','中信里昂'],['中信建投','中信建投'],['摩根士丹利','摩根士丹利'],
  ['中銀國際','中銀國際'],['BBSB','BBSB'],['民銀','民銀'],
  ['J.P. Morgan','摩根大通'],['J.P.Morgan','摩根大通'],['J.P.','摩根大通'],['摩根大通','摩根大通'],['JPM','摩根大通'],['摩根','摩根大通'],['德意志','德意志'],['星展','星展'],
  ['麥格理','麥格理'],['花旗','花旗'],['高盛','高盛'],['瑞銀','瑞銀'],['UBS','瑞銀'],['BofA','美銀'],['美國銀行','美銀'],['Merrill','美銀'],['美林','美銀'],
  ['滙豐','滙豐'],['匯豐','滙豐'],['富途','富途'],['老虎','老虎']];
/* ---- 2026 全年总览：按月份并排铺开 ---- */
let _yearHtml='', _yearHistRef=null;
function yearOverviewHtml(){
  if(_yearHistRef===HIST && _yearHtml) return _yearHtml;
  const all=((HIST&&HIST.by_month)||[]).filter(m=>m&&m.ym);
  const ms=all.filter(m=>m.ym.indexOf('2026')===0).sort((a,b)=>a.ym.localeCompare(b.ym));
  if(!ms.length) return '';
  let n=0,up=0,down=0,sum=0,wsum=0;
  ms.forEach(m=>{ const c=m.n||0; n+=c; up+=(m.up||0); down+=(m.down||0);
    if(m.avg!=null){ sum+=m.avg*c; wsum+=c; } });
  const avgAll=wsum?sum/wsum:null, brAll=n?down/n*100:null;
  let best=null,worst=null;
  ms.forEach(m=>{ if(m.avg==null||!(m.n)) return;
    if(!best||m.avg>best.avg) best=m; if(!worst||m.avg<worst.avg) worst=m; });
  const yk=(k,v,c)=>'<div class="yk"><div class="yk-k">'+k+'</div><div class="yk-v"'+(c?' style="color:'+c+'"':'')+'>'+v+'</div></div>';
  const kpis='<div class="year-kpis">'+
    yk('全年有效样本', n+' 只')+
    yk('首日破发率', brAll!=null?brAll.toFixed(1)+'%':'—', brAll>35?'var(--pos)':'')+
    yk('首日平均涨幅', avgAll!=null?pct(avgAll):'—', avgAll!=null?pTone(avgAll):'')+
    yk('上涨 / 下跌', up+' / '+down)+
    yk('最强月份', best?(best.ym.slice(5)+' 月 '+(best.avg>=0?'+':'')+best.avg.toFixed(0)+'%'):'—', best?pTone(best.avg):'')+
    yk('最弱月份', worst?(worst.ym.slice(5)+' 月 '+(worst.avg>=0?'+':'')+worst.avg.toFixed(0)+'%'):'—', worst?pTone(worst.avg):'')+
  '</div>';
  const cards='<div class="year-grid">'+ms.map(m=>{
    const av=(m.avg!=null?m.avg:null);
    const cls=(av!=null&&av>0)?' up':((av!=null&&av<0)?' down':'');
    const b=m.best||{}, w0=m.worst||{};
    const win=(m.up!=null&&m.n)?(m.up/m.n*100):null;
    return '<div class="ycard'+cls+'">'+
      '<div class="ycard-m"><span>'+esc(m.ym.slice(5))+' 月</span><span class="ycard-n">n='+(m.n||0)+'</span></div>'+
      '<div class="ycard-avg" style="color:'+(av!=null?pTone(av):'var(--ink3)')+'">'+(av!=null?pct(av):'—')+'</div>'+
      '<div class="ycard-sub">中位 '+(m.med!=null?pct(m.med):'—')+'　胜率 '+(win!=null?win.toFixed(0)+'%':'—')+'<br>破发 '+(m.break_rate!=null?m.break_rate.toFixed(0)+'%':'—')+'　涨/跌 '+(m.up||0)+'/'+(m.down||0)+'</div>'+
      '<div class="ycard-w">最佳 '+esc(b.name||'—')+' <b style="color:'+pTone(b.fc||0)+'">'+(b.fc!=null?pct(b.fc):'—')+'</b><br>最差 '+esc(w0.name||'—')+' <b style="color:'+pTone(w0.fc||0)+'">'+(w0.fc!=null?pct(w0.fc):'—')+'</b></div>'+
    '</div>';
  }).join('')+'</div>';
  let mx=1; ms.forEach(m=>{ if(m.avg!=null) mx=Math.max(mx,Math.abs(m.avg)); });
  const bars='<div class="year-bars"><div class="year-cap">2026 各月首日平均涨幅走势（正绿负红 · 条长＝涨幅绝对值）</div>'+
    '<div class="hbar-list">'+ms.map(m=>{
      const av=(m.avg!=null?m.avg:0), w=Math.max(2, Math.abs(av)/mx*100);
      return '<div class="hbar-row"><div class="hbar-lab">'+esc(m.ym.slice(5))+' 月<em class="hbar-n">n='+(m.n||0)+'</em></div>'+
        '<div class="hbar-track"><span class="hbar-fill" style="width:'+w.toFixed(1)+'%;background:linear-gradient(90deg,'+
        (av>=0?'rgba(31,164,99,.85),rgba(31,164,99,.5)':'rgba(212,48,44,.85),rgba(212,48,44,.5)')+')"></span></div>'+
        '<div class="hbar-val" style="color:'+pTone(av)+'">'+(av>=0?'+':'')+av.toFixed(1)+'%</div></div>';
    }).join('')+'</div></div>';
  const rng=ms[0].ym+' ~ '+ms[ms.length-1].ym;
  const _r='<div class="year-wrap" id="yearOverview">'+
    '<div class="year-head"><h3><span class="yr">2026 全年总览</span> · 按月并排铺开</h3>'+
      '<span class="year-sub">'+ms.length+' 个月 · 有效样本 '+n+' 只 · '+rng+'</span></div>'+
    kpis+cards+bars+
    '<div class="year-note">仅统计 2026 年内已上市且有首日收盘价的新股；首日涨幅为首日收盘价相对最终发售价，按当月样本简单平均，未扣交易费用与汇率。</div>'+'</div>';
  _yearHistRef=HIST; _yearHtml=_r; return _r;
}

// 联席保荐人一律以顿号/分号分隔；中文逗号仅为"（中金，獨家）"这类句内标点，不能当分隔符。
// 先剥掉圆括号整段（含"，獨家""，聯席"等说明），再拆分，避免产生"獨家）"脏品牌。
function splitSponsors(n){
  return String(n==null?'':n).replace(/（[^）]*）/g,' ').replace(/\([^)]*\)/g,' ')
    .split(/[、；;]/).map(s=>s.trim()).filter(Boolean);
}
function brandOf(n){
  if(!n) return '';
  const first=splitSponsors(n)[0]||String(n).trim();
  for(let i=0;i<BRAND_ALIAS.length;i++){ if(first.toUpperCase().indexOf(BRAND_ALIAS[i][0].toUpperCase())>=0) return BRAND_ALIAS[i][1]; }
  for(let i=0;i<SPONSOR_BRANDS.length;i++){ if(first.indexOf(SPONSOR_BRANDS[i])>=0) return SPONSOR_BRANDS[i]; }
  const s=String(n);
  for(let i=0;i<SPONSOR_BRANDS.length;i++){ if(s.indexOf(SPONSOR_BRANDS[i])>=0) return SPONSOR_BRANDS[i]; }
  return first.replace(/(金融控股|金融集團|融資|證券|國際|控股|集團|資本|有限公司|（香港）|\(香港\)|香港)/g,'').replace(/[（(].*?[)）]/g,'').trim().slice(0,8);
}
// 返回一只新股的全部联席保荐人品牌（去重、保序）
function brandsOf(sp){
  return splitSponsors(sp).map(brandOf).filter((v,i,a)=>v&&a.indexOf(v)===i);
}
function hItems(){ return ((HIST&&HIST.items)||[]).filter(x=>x.fc!=null&&!isNaN(x.fc)); }
function hStat(rows){
  const v=rows.map(x=>x.fc).filter(x=>x!=null&&!isNaN(x));
  if(!v.length) return null;
  const n=v.length, up=v.filter(x=>x>0).length, down=v.filter(x=>x<0).length;
  const S=v.slice().sort((a,b)=>a-b);
  const med=n%2?S[(n-1)/2]:(S[n/2-1]+S[n/2])/2;
  return {n:n,up:up,down:down,avg:v.reduce((a,b)=>a+b,0)/n,med:med,br:down/n*100,win:up/n*100};
}
function hComp(items,keyFn){
  const m={}; items.forEach(x=>{const k=keyFn(x); if(k==null) return; (m[k]=m[k]||[]).push(x);});
  const order=Object.keys(m);
  return order.map(k=>({label:k, st:hStat(m[k])})).filter(r=>r.st);
}
function pct(v){ return (v>=0?'+':'')+v.toFixed(1)+'%'; }
function pTone(v){ return v>0?'var(--green)':v<0?'var(--pos)':'var(--ink2)'; }
function _win(r){ if(r.st.win!=null) return r.st.win; if(r.st.n&&r.st.up!=null) return r.st.up/r.st.n*100; return null; }
function _br(r){ if(r.st.br!=null) return r.st.br; if(r.st.break_rate!=null) return r.st.break_rate; return null; }
function hTable(rows,labelHead){
  if(!rows||!rows.length) return '<div class="h-empty">暂无足够历史样本</div>';
  rows=rows.filter(r=>r&&r.st&&r.st.n);
  if(!rows.length) return '<div class="h-empty">暂无足够历史样本</div>';
  return '<table class="ht"><thead><tr><th>'+labelHead+'</th><th>样本</th><th>首日胜率</th><th>平均首日</th><th>破发率</th></tr></thead><tbody>'+
    rows.map(r=>{const w=_win(r),b=_br(r),a=r.st.avg;
      return '<tr><td>'+esc(r.label)+'</td><td class="num">'+r.st.n+'</td>'+
      '<td class="num">'+(w!=null?w.toFixed(0)+'%':'—')+'</td>'+
      '<td class="num" style="color:'+(a!=null?pTone(a):'var(--ink3)')+'">'+(a!=null?pct(a):'—')+'</td>'+
      '<td class="num">'+(b!=null?b.toFixed(0)+'%':'—')+'</td></tr>';}).join('')+
    '</tbody></table>';
}
function hMineOne(br){
  const mine=hItems().filter(x=>brandsOf(x.sp).indexOf(br)>=0);
  if(!mine.length) return '';
  const st=hStat(mine);
  const thin=st.n<3?'<span class="h-mine-thin">样本仅 '+st.n+' 只，胜率参考性弱</span>':'';
  return '<div class="h-mine"><div class="h-mine-h">同一保荐人 · '+esc(br)+' 的历史项目（'+st.n+' 只）</div>'+
    '<div class="h-mine-s">首日胜率 <b>'+st.win.toFixed(0)+'%</b>　平均首日 <b style="color:'+pTone(st.avg)+'">'+pct(st.avg)+'</b>　破发率 '+st.br.toFixed(0)+'%'+thin+'</div>'+
    '<div class="h-mine-list">'+mine.slice(0,10).map(x=>'<span class="h-chip">'+esc(x.name||x.code)+
      '<em style="color:'+pTone(x.fc)+'">'+pct(x.fc)+'</em></span>').join('')+'</div></div>';
}
// 联席保荐人逐家展示（如中信建投＋平安各一张），按样本数从多到少
function hMine(sp){
  const brands=brandsOf(sp); if(!brands.length) return '';
  const items=hItems();
  const ranked=brands.map(b=>({b:b,n:items.filter(x=>brandsOf(x.sp).indexOf(b)>=0).length}))
                     .sort((a,c)=>c.n-a.n).map(x=>x.b);
  return ranked.map(hMineOne).join('');
}
const _ENTRY_BK=[[15000,'≥1.5 万'],[8000,'0.8–1.5 万'],[3000,'0.3–0.8 万'],[0,'<0.3 万']];
const _SUB_BK=[[1000,'≥1000×'],[200,'200–1000×'],[50,'50–200×'],[0,'<50×']];
function _bk(v,bk){ if(v==null) return null; for(let i=0;i<bk.length;i++){ if(v>=bk[i][0]) return bk[i][1]; } return bk[bk.length-1][1]; }

const _MCAP_BK=[[CONNECT_GATE_HKD,'≥93 亿（达港股通门槛）'],[50e8,'50–93 亿'],[0,'<50 亿']];
function histFor(dimKey,s){
  const items=hItems(); if(!items.length) return null;
  const o=s.offer||{}, sp=o.sponsor||'';
  const n=items.length;
  if(dimKey==='issuer'){
    const rows=hComp(items,x=>x.tier||'未识别');
    return {short:'保荐人战绩', body:hMine(sp)+
      '<div class="h-cap">保荐人层级 × 首日表现（近样本 '+n+' 只）</div>'+hBars(rows)+
      '<div class="h-cap">明细</div>'+hTable(rows,'保荐人层级')};
  }
  if(dimKey==='cornerstone'){
    const rows=hComp(items,x=>x.cs?'有基石':'无基石');
    return {short:'基石与锁仓结构', body:'<div class="h-cap">有无基石投资者的历史首日对照</div>'+
      hBars(rows)+'<div class="h-cap">明细</div>'+hTable(rows,'基石')};
  }
  if(dimKey==='heat'){
    const rows=hComp(items,x=>_bk(x.sub,_SUB_BK));
    return {short:'市场热度与情绪', body:'<div class="h-cap">按公开发售超购倍数分档的历史首日对照</div>'+
      hBars(rows)+'<div class="h-cap">明细</div>'+hTable(rows,'超购档位')};
  }
  if(dimKey==='institution'){
    const rows=hComp(items,x=>x.gs?'有绿鞋':'无绿鞋');
    return {short:'机构认可度 · 绿鞋', body:'<div class="h-cap">有无超额配股权（绿鞋）的历史首日对照</div>'+
      hBars(rows)+'<div class="h-cap">明细</div>'+hTable(rows,'绿鞋')};
  }
  if(dimKey==='valuation'){
    const rows=hComp(items,x=>_bk(x.entry,_ENTRY_BK));
    return {short:'估值与定价', body:'<div class="h-cap">按一手入场费分档的历史首日对照</div>'+
      hBars(rows)+'<div class="h-cap">明细</div>'+hTable(rows,'一手入场费')};
  }
  if(dimKey==='structure'){
    const r1=hComp(items,x=>x.mb?'机制B':'机制A'), r2=hComp(items,x=>x.old?'含老股':'无老股');
    return {short:'筹码与发售结构', body:'<div class="h-cap">机制 A / 机制 B 的历史首日对照</div>'+
      hBars(r1)+'<div class="h-cap">是否含老股销售</div>'+hBars(r2)+
      '<div class="h-cap">明细</div>'+hTable(r1,'发售机制')+hTable(r2,'老股销售')};
  }
  if(dimKey==='funding'){
    const rows=((HIST&&HIST.by_month)||[]).map(m=>({label:m.ym, st:m})).filter(r=>r.st&&r.st.n);
    return {short:'资金与档期 · 月份', body:'<div class="h-cap">按月统计的历史首日破发率与平均涨幅</div>'+
      hBars(rows)+'<div class="h-cap">明细</div>'+hTable(rows,'月份')};
  }
  if(dimKey==='connect'){
    const mcap=o.market_cap_hkd||o.mcap||null;
    const rows=hComp(items.filter(x=>x.mktcap),x=>_bk(x.mktcap,_MCAP_BK));
    const m=(HIST&&HIST.market)||{};
    return {short:'入通预期 · 市场基准', body:
      '<div class="h-cap">按上市市值分档（港股通门槛约 '+CONNECT_GATE_YI+' 亿港元）</div>'+(rows.length?hBars(rows)+hTable(rows,'上市市值'):'<div class="h-empty">市值样本仍在累积</div>')+
      '<div class="h-cap">全部样本市场基准</div>'+hTable([{label:'全部样本', st:m}],'样本')};
  }
  return null;
}
const HIST_DIMS=[["issuer","发行人与保荐人"],["cornerstone","基石与锁仓结构"],["heat","市场热度与情绪"],
  ["institution","机构认可度 · 绿鞋"],["valuation","估值与定价"],["structure","筹码与发售结构"],
  ["funding","资金与档期 · 月份"],["connect","入通预期 · 市场基准"]];
let _histDim='issuer';

function hBars(rows,unit){
  if(!rows || !rows.length) return '<div class="h-empty">暂无足够历史样本</div>';
  rows=rows.filter(r=>r&&r.st&&r.st.n);
  if(!rows.length) return '<div class="h-empty">暂无足够历史样本</div>';
  let mx=0; rows.forEach(r=>{ mx=Math.max(mx, _win(r)||0); });
  return '<div class="hbar-list">'+rows.map(r=>{
    const win=_win(r)||0;
    const w=Math.max(2, mx? win/mx*100 : 0);
    const t=r.st.avg, col=pTone(t);
    return '<div class="hbar-row"><div class="hbar-lab">'+esc(r.label)+
      '<em class="hbar-n">n='+r.st.n+'</em></div>'+
      '<div class="hbar-track"><span class="hbar-fill" style="width:'+w.toFixed(1)+'%;background:linear-gradient(90deg,'+
      (t>=0?'rgba(31,164,99,.85),rgba(31,164,99,.5)':'rgba(212,48,44,.85),rgba(212,48,44,.5)')+')"></span></div>'+
      '<div class="hbar-val" style="color:'+col+'">胜率 '+win.toFixed(0)+'%　均 '+(t!=null?pct(t):'—')+'</div></div>';
  }).join('')+'</div>';
}

/* ---- 保荐人层级：按档位聚合到“品牌”，供点击展开查看是哪几家 ---- */
function tierBrandStats(){
  const all=((HIST&&HIST.items)||[]);
  const out={}; TIER_ORDER.forEach(t=>{ out[t]={brands:{},proj:0,fc:[]}; });
  all.forEach(x=>{
    const sp=x.sp||''; if(!sp||sp.charAt(0)==='無') return;
    const t0=x.tier||'';
    if(out[t0]){ out[t0].proj++; if(x.fc!=null&&!isNaN(x.fc)) out[t0].fc.push(x.fc); }
    const seen={};
    splitSponsors(sp).forEach(nm=>{
      const t=tierOf(nm); if(!t) return;
      const b=brandOf(nm)||nm;
      if(seen[t+'|'+b]) return; seen[t+'|'+b]=1;
      const o=out[t].brands[b]=out[t].brands[b]||{brand:b,n:0,fc:[]};
      o.n++; if(x.fc!=null&&!isNaN(x.fc)) o.fc.push(x.fc);
    });
  });
  return out;
}
function _statOf(fc){
  const v=(fc||[]).filter(x=>x!=null&&!isNaN(x));
  if(!v.length) return {n:0,win:null,avg:null};
  const up=v.filter(x=>x>0).length;
  return {n:v.length,win:up/v.length*100,avg:v.reduce((a,b)=>a+b,0)/v.length};
}
function tierPanelHtml(t){
  const stats=tierBrandStats()[t]||{brands:{},proj:0,fc:[]};
  const kw = t==='一线'?FIRST_TIER:(t==='二线'?SECOND_TIER:null);
  const add = TIER_ADD[t]!=null?('＋'+TIER_ADD[t]+' 分'):'＋0 分';
  const brands=Object.keys(stats.brands).map(k=>{
    const o=stats.brands[k], s=_statOf(o.fc);
    return {brand:o.brand,n:o.n,win:s.win,avg:s.avg,stat:s};
  }).sort((a,b)=>b.n-a.n||(b.stat.n-a.stat.n));
  const rows=brands.length?brands.map(b=>
      '<tr><td>'+esc(b.brand)+'</td><td class="num">'+b.n+'</td>'+
      '<td class="num">'+(b.win!=null?b.win.toFixed(0)+'%':'—')+'</td>'+
      '<td class="num" style="color:'+(b.avg!=null?pTone(b.avg):'var(--ink3)')+'">'+(b.avg!=null?pct(b.avg):'—')+'</td></tr>').join('')
    :'<tr><td colspan="4" class="h-empty">该档暂无识别到的保荐人</td></tr>';
  const kwHtml = kw?('<div class="tp-kw"><span class="tp-kw-l">判定关键词（共 '+kw.length+' 个）</span>'+
      kw.map(k=>'<span class="tp-chip">'+esc(k)+'</span>').join('')+'</div>')
    :'<div class="tp-kw"><span class="tp-kw-l">判定</span>其余未命中一／二线关键词的投行，均归入本档。</div>';
  return '<div class="tp-hd"><b>'+t+'</b><span class="tp-add">'+add+'</span>'+
      '<span class="tp-sub">识别到 <b>'+brands.length+'</b> 家机构 · 覆盖 <b>'+stats.proj+'</b> 只样本</span></div>'+
    kwHtml+
    '<table class="ht tp-tab"><thead><tr><th>机构</th><th>项目数</th><th>首日胜率</th><th>平均首日</th></tr></thead><tbody>'+rows+'</tbody></table>'+
    '<div class="tp-note">机构按招股章程署名的品牌归并；一家机构同时保荐多个项目时分别计入。「项目数」为该品牌出现在样本中的次数，联合保荐亦计入。</div>';
}
let _tierView='一线';
let _histAllHtml = '';

function renderHistory(){
  const el=document.getElementById('history'); if(!el) return;
  if(!HIST || !hItems().length){ el.innerHTML='<div class="h-empty">历史样本尚未生成，请先运行更新脚本（一键刷新）。</div>'; return; }
  const m=HIST.market||{}, w=HIST.window||{};
  const tg=document.getElementById('histTag');
  if(tg) tg.textContent='样本 '+(w.n_valid||hItems().length)+' 只 · '+(w.from||'—')+' ~ '+(w.to||'—');
  const card=(k,v,c)=>'<div class="hc"><div class="hc-k">'+k+'</div><div class="hc-v"'+(c?' style="color:'+c+'"':'')+'>'+v+'</div></div>';
  const cards='<div class="hc-cards">'+
    card('样本区间',(w.from||'—')+' ~ '+(w.to||'—'))+
    card('有效样本', (w.n_valid||hItems().length)+' 只')+
    card('首日破发率', (m.break_rate!=null?m.break_rate.toFixed(1)+'%':'—'), m.break_rate>35?'var(--pos)':'')+
    card('首日平均涨幅', (m.avg!=null?pct(m.avg):'—'), pTone(m.avg))+
    card('首日中位涨幅', (m.med!=null?pct(m.med):'—'), pTone(m.med))+
    card('首日上涨 / 下跌', (m.up!=null?m.up+' / '+m.down:'—'))+
  '</div>';

  const items=hItems();
  const chips='<div class="hd-chips">'+HIST_DIMS.map(d=>
    '<button type="button" class="hd-chip'+(_histDim===d[0]?' on':'')+'" data-dim="'+d[0]+'">'+d[1]+'</button>').join('')+'</div>';

  const cs=cur || STOCKS[0] || null;
  const hf=histFor(_histDim, cs||{offer:{}});
  const panel= hf ? ('<div class="hd-panel"><div class="hd-panel-h">'+esc(hf.short)+'</div>'+hf.body+'</div>')
                  : '<div class="hd-panel"><div class="h-empty">该维度暂无历史样本</div></div>';

  // 保荐人战绩榜：联席保荐人逐家计入（同一项目内同品牌只计一次）
  const map={};
  items.forEach(x=>{ if(!x.sp) return; brandsOf(x.sp).forEach(b=>{ (map[b]=map[b]||[]).push(x); }); });
  const board=Object.keys(map).map(k=>({label:k, st:hStat(map[k])})).filter(r=>r.st.n>=2)
    .sort((a,b)=>b.st.n-a.st.n||b.st.win-a.st.win).slice(0,14);
  const boardHtml=board.length?('<table class="ht"><thead><tr><th>保荐人</th><th>样本</th><th>首日胜率</th><th>平均首日</th><th>破发率</th></tr></thead><tbody>'+
      board.map(r=>'<tr><td>'+esc(r.label)+'</td><td class="num">'+r.st.n+'</td><td class="num">'+r.st.win.toFixed(0)+'%</td>'+
        '<td class="num" style="color:'+pTone(r.st.avg)+'">'+pct(r.st.avg)+'</td><td class="num">'+r.st.br.toFixed(0)+'%</td></tr>').join('')+
      '</tbody></table>'):'<div class="h-empty">保荐人样本仍较少（随每次刷新累积）</div>';

  // 最近上市明细
  const latest=items.slice(0,18);
  const latestHtml='<table class="ht"><thead><tr><th>新股</th><th>上市日</th><th>保荐人</th><th>超购</th><th>首日</th></tr></thead><tbody>'+
    latest.map(x=>'<tr><td>'+esc(x.name||x.code)+' <em class="hbar-n">'+esc(x.code)+'</em></td><td class="num">'+esc((x.listing||'—').slice(5))+'</td>'+
      '<td>'+esc((x.sp||'—').split(/[、；;]/)[0])+'</td><td class="num">'+(x.sub!=null?x.sub.toFixed(0)+'×':'—')+'</td>'+
      '<td class="num" style="color:'+pTone(x.fc)+'">'+(x.fc!=null?pct(x.fc):'—')+'</td></tr>').join('')+'</tbody></table>';

  const tn=(HIST&&HIST.items)?HIST.items.length:0;
  const spDef='<div class="hist-note tier-def" style="margin-top:0">'+
    '<b>保荐人层级定义</b>　三档<b>相对分层</b>（非港交所官方评级，仅作定价能力与护盘意愿的粗略代理）：对保荐人名称做<b>归一化子串匹配</b>（忽略繁简、空格与标点），<b>先比一线、再比二线，命中即定档</b>，一线优先（如「中銀國際」虽含二线词「中銀」，仍先判一线）。联席保荐人取最高档。点一下即可看是哪几家：'+
    '<div class="tier-tabs">'+TIER_ORDER.map(t=>'<button type="button" class="tier-tab'+(_tierView===t?' on':'')+'" data-tier="'+t+'">'+t+' <em>＋'+TIER_ADD[t]+'</em></button>').join('')+'</div>'+
    '<div class="tier-panel" id="tierPanel">'+tierPanelHtml(_tierView)+'</div>'+
    '<div class="tier-note">共 '+tn+' 只样本，保荐人逐只取自各股招股章程「參與全球發售的各方」章节（其中 1 只为第二上市・股份發售，无保荐人）。</div>'+
    '</div>';
  el.innerHTML=yearOverviewHtml()+cards+chips+panel+spDef+
    '<div class="hist-cols">'+
      '<div class="hist-col"><h3>保荐人历史战绩榜</h3>'+boardHtml+'</div>'+
      '<div class="hist-col"><h3>最近上市新股 · 首日表现</h3>'+latestHtml+'</div>'+
    '</div>'+
    '<details class="hist-all"><summary>展开：全部 '+hItems().length+' 只样本 · 保荐人与层级评估</summary>'+
    '<table class="ht"><thead><tr><th>代码</th><th>名称</th><th>上市日</th><th>保荐人</th><th>层级</th><th>首日</th></tr></thead><tbody data-lazy="all"></tbody></table></details>'+
    '<div class="hist-note">历史样本来自港交所披露易招股公告与配发结果、腾讯港股日K首日行情；保荐人逐只取自各股招股章程「參與全球發售的各方」章节，超购倍数取自华富财经《新股情報》。首日涨幅为首日收盘价相对最终发售价，未扣除交易费用。点击上方维度查看对应分组的历史胜率。</div>';

  el.querySelectorAll('.hd-chip').forEach(b=>b.addEventListener('click',function(){
    _histDim=this.getAttribute('data-dim'); renderHistory();
  }));
  el.querySelectorAll('.tier-tab').forEach(b=>b.addEventListener('click',function(){
    _tierView=this.getAttribute('data-tier');
    el.querySelectorAll('.tier-tab').forEach(x=>x.classList.toggle('on', x.getAttribute('data-tier')===_tierView));
    const p=document.getElementById('tierPanel'); if(p) p.innerHTML=tierPanelHtml(_tierView);
  }));
  // 提速：近两百行的「全部样本」表改为展开时才渲染，首屏与切换维度时不再重建大段 DOM
  el.querySelectorAll('details.hist-all').forEach(function(d){
    const fill=function(){
      const tb=d.querySelector('tbody[data-lazy="all"]'); if(!tb) return;
      if(!_histAllHtml){
        _histAllHtml=hItems().slice().sort((a,b)=>String(b.listing||'').localeCompare(String(a.listing||''))).map(function(x){
          return '<tr><td class="num">'+esc(x.code)+'</td><td>'+esc(x.name||'—')+'</td><td class="num">'+esc((x.listing||'—').slice(0,10))+'</td>'+
            '<td>'+esc(x.sp||'—')+'</td><td>'+esc(x.tier||'—')+'</td>'+
            '<td class="num" style="color:'+pTone(x.fc)+'">'+(x.fc!=null?pct(x.fc):'—')+'</td></tr>';
        }).join('');
      }
      tb.innerHTML=_histAllHtml;
    };
    if(d.open) fill(); else d.addEventListener('toggle',function(){ if(d.open) fill(); });
  });
}

/* ================= 应用新数据并整体重渲染 ================= */
function applyData(nd, ngrey){
  _histAllHtml='';
  window.__IPO_DATA__=nd;
  D=nd; DIMS=nd.dims; STOCKS=nd.stocks;
  if(ngrey && (ngrey.items||[]).length){ GREY=ngrey; window.__IPO_GREY__=ngrey; }
  const _pick=()=>{const op=STOCKS.filter(isOpen);return STOCKS.find(s=>s.status==='招股中')||op.sort((a,b)=>b.total-a.total)[0]||STOCKS[0]||null;};cur=_pick();
  SIM=null;
  applyRealMargin(cur);
  rerenderAll();
}
function rerenderAll(){
  renderHero(); renderCalendar(); renderGrey(); renderStockTabs(); renderTabs(); renderTable();
  renderDetail(); renderLottery(); renderSim(); renderHistory(); renderMethod(); renderPlaybook(); renderFoot();
}

/* ================= init ================= */
function init(){
  const op=STOCKS.filter(isOpen);
  cur = STOCKS.find(s=>s.status==='招股中') || op.sort((a,b)=>b.total-a.total)[0] || STOCKS[0] || null;
  applyRealMargin(cur);
  renderHero(); renderCalendar(); renderGrey(); renderStockTabs(); renderTabs(); renderTable();
  renderDetail(); renderLottery(); renderSim(); renderHistory(); renderMethod(); renderPlaybook(); renderFoot();
  applyOnlineUI();
  document.getElementById('btnRefresh').addEventListener('click',tryRefresh);
  var _bc=document.getElementById('btnCopy');
  if(_bc) _bc.addEventListener('click',copySummary);
  var _ye=document.getElementById('yearEntry');
  if(_ye) _ye.addEventListener('click',function(){
    var t=document.getElementById('yearOverview')||document.getElementById('sec-history');
    if(!t) return;
    t.scrollIntoView({behavior:'smooth',block:'start'});
    var yo=document.getElementById('yearOverview');
    if(yo){ yo.classList.remove('flash'); void yo.offsetWidth; yo.classList.add('flash'); }
  });
  document.getElementById('btnCsv').addEventListener('click',exportCsv);
  document.getElementById('modalX').addEventListener('click',closeModal);
  document.getElementById('modalMask').addEventListener('click',e=>{if(e.target.id==='modalMask')closeModal();});
}
init();'''

_CORE = r'''/* ============================================================================
 * 港股打新 · 浏览器端引擎（HK IPO Web Engine）
 * 移植自 hk_ipo_engine.py：公告检索 / PDF 解析 / 华富孖展 / 八维评分 / 拥挤度
 * 新增：做盘（庄家/厨子）信号采集（官方股權集中警示 + 暗盘爆炒稿 + 厨名历史）
 * 同时兼容 Node（用于离线校准）与浏览器（pdf.js 注入）。
 * ==========================================================================*/
(function (root, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else root.IPOENGINE = factory();
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';

  var BASE = 'https://www1.hkexnews.hk';
  var SEARCH = BASE + '/search/titleSearchServlet.do';
  var QUAM_SEARCH = 'https://www.quamnet.com/api/v1/search/results/web';

  /* --------------------------------------------------------------- 名单库 */
  var FIRST_TIER_SPONSORS = ['中金','中信','華泰','华泰','摩根士丹利','Morgan Stanley','大摩','高盛','Goldman','瑞銀','瑞银','UBS','美銀','美银','J.P. Morgan','JPMorgan','小摩','摩根大通','招銀國際','招银国际','海通國際','海通国际','建銀國際','建银国际','中信建投','瑞信','滙豐','汇丰','HSBC','花旗','Citi','Citigroup','德意志','里昂','CLSA','中銀國際','中银国际','中國國際金融','中国国际金融','美林','美林證券','Merrill'];
  var SECOND_TIER_SPONSORS = ['中銀','中银','工銀','工银','交銀','交银','農銀','农银','光大','國泰君安','国泰君安','海通','招商','東方','东方','廣發','广发','申萬','申万','興證','兴证','天風','天风','國信','国信','平安','渣打','星展','DBS','大和','Daiwa','野村','Nomura','麥格理','麦格理','Macquarie','巴克萊','巴克莱','法巴','東方匯理','CICC','中國銀河','中国银河','國金','国金'];
  var STAR_CORNERSTONES = ['高瓴','Hillhouse','红杉','红杉资本','Sequoia','淡马锡','Temasek','新加坡政府投资','GIC','中信','CITIC','中信建投','中信资本','贝莱德','BlackRock','瑞银','UBS','摩根大通','JPMorgan','J.P. Morgan','卡塔尔投资局','Qatar','腾讯','Tencent','易方达','高毅','博裕','Boyu','奥博','OrbiMed','睿远','正心谷','汉康','真脉','泰康','平安','招银','中投','CIC','社保','富达','Fidelity','奔驰','比亚迪','阿里','Alibaba','Baillie','景林','礼来','Lilly','诺和','Novo','国家集成电路','国调基金','国新','中金资本','红杉中国','IDG','MSDC','GIC Pte','云锋','春华','中信证券'];
  var HOT_SECTORS = [
    ['AI·算力', ['人工智能','AI','算力','大模型','算法','机器视觉','智能']],
    ['半导体', ['半导体','芯片','晶圓','晶圆','封裝','封装','集成电路','SoC','存儲','存储','光刻']],
    ['机器人', ['机器人','機械人','智能制造','无人机','無人機','自动驾驶','自動駕駛']],
    ['创新药·生物', ['创新药','創新藥','生物','医药','醫藥','药物','藥物','临床','臨床','制药','製藥','诊断','診斷','医疗器械','疫苗']],
    ['新能源·储能', ['储能','儲能','新能源','光伏','锂','鋰','电池','電池','氢能','氫能','风电','風電']],
    ['消费·餐饮', ['餐饮','餐飲','食品','茶饮','茶飲','零售','消费','消費','服装','服裝']]
  ];
  var COLD_SECTORS = [
    ['物管·内房', ['物业','物業','地产','地產','房企','房產']],
    ['传统制造', ['建材','化工','造纸','造紙','纺织','紡織','钢铁','鋼鐵']]
  ];
  var EXCHANGE_BODIES = ['香港交易及結算所有限公司','香港聯合交易所有限公司','香港中央結算有限公司','香港交易及结算所有限公司','香港联合交易所有限公司','香港中央结算有限公司'];
  var BROKER_NAMES = ['輝立','富途','盈立','耀才','華盛','信誠','艾德','老虎','華泰','中銀','匯豐','恒生','渣打','星展','大新','東亞','國泰君安','交銀','招商','海通','廣發','申萬','建銀','工銀','長橋','微牛','尊嘉','華富','盈透','利弗莫爾','華贏','uSmart','致富','時富'];

  /* ----------------------------------------------------------- 工具函数 */
  function clamp(v, lo, hi) { lo = lo == null ? 20 : lo; hi = hi == null ? 100 : hi; return Math.max(lo, Math.min(hi, Math.round(v))); }
  function fnum(s) { return parseFloat(String(s).replace(/,/g, '')); }
  function inum(s) { return parseInt(String(s).replace(/,/g, ''), 10); }
  function flat(text) { return String(text).replace(/[ \t　]+/g, ' '); }
  function cleanCompany(s) {
    s = String(s || '').replace(/\s+/g, '');
    var pre = ['本公告所用界定詞彙與','本公告所用詞彙與','本公告所用詞彙應與','本公告所用詞彙','否則本公告所用詞彙與','務請細閱由','決定是否投資於提呈發售的股份前應閱覽','本公司','及','與','由','為'];
    for (var i = 0; i < pre.length; i++) {
      if (s.indexOf(pre[i]) === 0 && s.length > pre[i].length + 6) return s.slice(pre[i].length);
    }
    return s;
  }
  function matchList(text, names) {
    var hit = [];
    names.forEach(function (n) { if (text.indexOf(n) >= 0 && hit.indexOf(n) < 0) hit.push(n); });
    return hit;
  }
  var SP_STRIP_RE = /[\s\u3000\.·．・（）()【】\[\]，,、。;；:：\/\\\-—_]+/g;
  var SP_PREFIX = ['（按英文字母順序排列）','（按英文字母順序）','（按英文首字母排序）','(按英文字母順序排列)','(按英文字母順序)','(按英文首字母排序)','代表及獨家保薦人兼整體協調人','和保薦人兼整體協調人','獨家保薦人兼整體協調人','保薦人兼整體協調人','資本市場中介機構','聯席保薦人','整體協調人','獨家保薦人','保薦人','代表','樓','致'];
  function spNorm(s) { return String(s || '').replace(SP_STRIP_RE, '').toLowerCase(); }
  var FIRST_TIER_N = FIRST_TIER_SPONSORS.map(spNorm);
  var SECOND_TIER_N = SECOND_TIER_SPONSORS.map(spNorm);
  function cleanSpName(x) {
    x = String(x || '').trim().replace(/^[\.\s·、和及\u3000]+/, '');
    var changed = true;
    while (changed) {
      changed = false;
      for (var i = 0; i < SP_PREFIX.length; i++) {
        var p = SP_PREFIX[i];
        if (x.indexOf(p) === 0) { x = x.slice(p.length).replace(/^[、和及 \u3000]+/, ''); changed = true; break; }
      }
    }
    return x;
  }
  function sponsorTier(s) {
    var sn = spNorm(s);
    if (FIRST_TIER_N.some(function (k) { return sn.indexOf(k) >= 0; })) return '一线';
    if (SECOND_TIER_N.some(function (k) { return sn.indexOf(k) >= 0; })) return '二线';
    return '中小';
  }
  function pad(n) { return (n < 10 ? '0' : '') + n; }
  // 复刻 CPython round(x, nd) 的 half-to-even：依据该 double 的精确十进制展开判定，
  // 不用先乘 10 取整（65.35*10 在浮点上恰为 653.5，Math.round 会误进位）。
  // 关键：toPrecision(21) 还原真实值——如 57.65 的真实展开是 57.64999…，应舍；65.45 真实展开是 65.45000…1，应入。
  // 已用 Python 标准答案与 14 只真实标的逐只校准：65.35→65.3，58.55→58.5，57.65→57.6，65.45→65.5。
  function roundLikePy(value, nd) {
    if (nd == null) nd = 0;
    if (!isFinite(value)) return value;
    var neg = value < 0, x = neg ? -value : value;
    var s = x.toPrecision(21);
    var mant = s, exp = 0, ei = s.indexOf('e');
    if (ei >= 0) { exp = +s.slice(ei + 1); mant = s.slice(0, ei); }
    if (mant.charAt(0) === '-') mant = mant.slice(1);
    var dot = mant.indexOf('.');
    if (dot >= 0) { mant = mant.replace('.', ''); exp -= (mant.length - dot); }
    var k = mant.length + (exp + nd); // 放大 10^nd 后小数点所在位置
    var intDigits, frac;
    if (k <= 0) { intDigits = '0'; frac = rep0(-k) + mant; }
    else if (k >= mant.length) { intDigits = mant + rep0(k - mant.length); frac = ''; }
    else { intDigits = mant.slice(0, k); frac = mant.slice(k); }
    var keep = BigInt(intDigits);
    var d0 = frac ? frac.charCodeAt(0) - 48 : 0;
    var rest = frac.slice(1);
    var hasTail = /[1-9]/.test(rest);
    if (d0 > 5 || (d0 === 5 && hasTail)) keep += 1n;            // > 半值：进位
    else if (d0 === 5 && !hasTail && (keep % 2n !== 0n)) keep += 1n; // 恰为半值：向偶
    var res = Number(keep) / Math.pow(10, nd);
    return neg ? -res : res;
  }
  function rep0(n) { var s = ''; for (var i = 0; i < n; i++) s += '0'; return s; }
  function parseDate(s) {
    var m = /^(\d{4})-(\d{1,2})-(\d{1,2})$/.exec(s || '');
    return m ? new Date(+m[1], +m[2] - 1, +m[3]) : null;
  }
  function annTs(a) {
    var m = /^(\d{2})\/(\d{2})\/(\d{4})\s+(\d{2}):(\d{2})$/.exec(a && a.date ? a.date : '');
    return m ? new Date(+m[3], +m[2] - 1, +m[1], +m[4], +m[5]).getTime() : -8.64e15;
  }
  function fmt(n) { return String(Math.round(n)).replace(/\B(?=(\d{3})+(?!\d))/g, ','); }

  /* ----------------------------------------------------------- 公告分类 */
  var IPO_OFFER_KEYS = ['全球發售','全球发售'];
  var IPO_RESULT_KEYS = ['最終發售價及配發結果','最终发售价及配发结果','配發結果公告','配发结果公告'];
  var NOISE_KEYS = ['供股','董事名單','董事名单','收購','收购','盈利警告','復牌','停牌','合併','合并','澄清','月報表','翌日披露'];
  function classify(title) {
    title = title || '';
    if (NOISE_KEYS.some(function (k) { return title.indexOf(k) >= 0; })) return 'noise';
    if (IPO_RESULT_KEYS.some(function (k) { return title.indexOf(k) >= 0; })) return 'result';
    if (IPO_OFFER_KEYS.some(function (k) { return title.indexOf(k) >= 0; })) return 'offer';
    return 'other';
  }

  /* ----------------------------------------------------------- PDF/文本解析 */
  // 规范化：pdf.js 浏览器提取时会在每个中文字间插入空格（如「發 售 股 份」），
  // 去掉「与中文字符相邻的空格」，使其与 pdfplumber 的无空格布局一致；
  // 对无此类空格的基准文本不产生任何改动，故两端共用同一套正则。
  function normCjk(t) {
    var s = String(t == null ? '' : t);
    // 1) 中文字符相邻（含字与括号/全角符号/数字/百分号）的水平空格去掉
    s = s.replace(/([一-鿿　-〿＀-￯（）])[ \t]+(?=[一-鿿　-〿＀-￯（）%0-9A-Za-z])/g, '$1');
    // 2) 数字/百分号/右括号/拉丁字母 与紧随的中文字符之间空格去掉（双向补漏）
    s = s.replace(/([0-9%）)A-Za-z])[ \t]+(?=[一-鿿　-〿＀-￯（）])/g, '$1');
    // 3) 数字与百分号/单位之间的空格去掉（如「約 15 %」「10 %」）
    s = s.replace(/([0-9.])[ \t]+(?=%)/g, '$1');
    return s;
  }
  function parseOffer(text) {
    var d = {};
    var F = flat(normCjk(text));
    var mm, pat, i;

    mm = /股份代號\s*[：:]\s*(\d{3,5})/.exec(F);
    if (mm) d.code = ('00000' + mm[1]).slice(-5);

    var co = /([一-龥（）()·]{2,30}?(?:股份有限公司|有限公司))/g, con;
    while ((con = co.exec(F)) !== null) {
      var name = con[1];
      if (EXCHANGE_BODIES.some(function (b) { return name.indexOf(b) >= 0; })) continue;
      if (['保薦人','證券','融資','會計','律師','賬簿','經辦'].some(function (x) { return name.indexOf(x) >= 0; })) continue;
      d.company = cleanCompany(name);
      break;
    }

    [['offer_shares', /全球發售[一-龥]{0,8}發售股份數目\s*[：:]\s*([\d,]+)\s*股/],
     ['hk_shares', /香港發售股份數目\s*[：:]\s*([\d,]+)\s*股/],
     ['intl_shares', /國際發售股份數目\s*[：:]\s*([\d,]+)\s*股/]]
      .forEach(function (kv) {
        if (kv[0] in d) return;
        var x = kv[1].exec(F);
        if (x) d[kv[0]] = inum(x[1]);
      });

    var capPats = [/最高發售價[格]?[^0-9]{0,44}?每股(?:H股|發售股份)([\d,]+\.?\d*)\s*港元/,
                  /發售價將不會高於每股發售股份([\d,]+\.?\d*)\s*港元/];
    for (i = 0; i < capPats.length; i++) { mm = capPats[i].exec(F); if (mm) { d.price_cap = fnum(mm[1]); break; } }
    var floorPats = [/預期(?:不會|不)低於每股(?:發售股份|H股)\s*([\d,]+\.?\d*)\s*港元/,
                     /不低於每股(?:發售股份|H股)\s*([\d,]+\.?\d*)\s*港元/];
    for (i = 0; i < floorPats.length; i++) { mm = floorPats[i].exec(F); if (mm) { d.price_floor = fnum(mm[1]); break; } }
    mm = /發售價範圍\s*([\d,]+\.?\d*)\s*港元\s*[—\-~至]\s*([\d,]+\.?\d*)\s*港元/.exec(F);
    if (mm) { if (d.price_floor == null) d.price_floor = fnum(mm[1]); if (d.price_cap == null) d.price_cap = fnum(mm[2]); }
    var minPats = [/最低發售價為每股(?:發售股份|H股)([\d,]+\.?\d*)\s*港元/,
                   /發售價將為每股H股([\d,]+\.?\d*)\s*港元/];
    for (i = 0; i < minPats.length; i++) { mm = minPats[i].exec(F); if (mm) { d.price_min = fnum(mm[1]); break; } }

    mm = /每手\s*([\d,]+)\s*股/.exec(F);
    if (mm) d.lot = inum(mm[1]);

    d.greenshoe = /超額配股權/.test(F);
    d.cornerstone = /基石投資者/.test(F);
    d.mechanism_b = /機制B/.test(F);
    d.adjust_right = /發售量調整權/.test(F);
    mm = /下調最多\s*([\d.]+)\s*%/.exec(F);
    if (mm) d.price_cut = fnum(mm[1]);

    var spPats = [
      /([一-龥A-Za-z（）()·&]{4,44}?(?:有限公司|Limited|LIMITED))[\s\S]{0,10}?(?:獨家|聯席|聯合)?保薦人/,
      /([一-龥A-Za-z（）()·]{4,40}?有限公司)\s*(?:擔任|作为)\s*(?:獨家|聯席)?保薦人/,
      /就全球發售而言，([一-龥A-Za-z（）()·\s]{3,60}?)擔任獨家保薦人/
    ];
    for (i = 0; i < spPats.length; i++) {
      mm = spPats[i].exec(F);
      if (mm) {
        var cand = mm[1].replace(/\s+/g, '');
        if (!EXCHANGE_BODIES.some(function (b) { return cand.indexOf(b.replace(/ /g, '')) >= 0; })) { d.sponsor = cand; break; }
      }
    }
    mm = /([一-龥A-Za-z（）()·\s]{3,50}?)作為穩定價格操作人/.exec(F);
    if (mm) d.stabilizing = mm[1].replace(/\s+/g, '').replace(/[（(].*$/, '').trim();

    function dt(label) {
      var re = new RegExp(label.replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + '[\\s\\.。…·]{0,160}?(\\d{4})年(\\d{1,2})月(\\d{1,2})日');
      var x = re.exec(F);
      return x ? (x[1] + '-' + pad(+x[2]) + '-' + pad(+x[3])) : null;
    }
    d.start_date = dt('香港公開發售開始');
    d.close_date = null;
    var closeLabs = ['完成電子認購申請的截止時間','完成電子申請的截止時間','使用網上白表服務完成電子申請的截止時間','遞交白色申請表格的截止時間','截止辦理香港公開發售申請登記','遞交申請的截止時間','辦理香港公開發售申請登記'];
    for (i = 0; i < closeLabs.length; i++) { d.close_date = dt(closeLabs[i]); if (d.close_date) break; }
    if (!d.close_date) {
      mm = /截止時間[\s\.。…·]{0,220}?(\d{4})年(\d{1,2})月(\d{1,2})日/.exec(F);
      if (mm) d.close_date = mm[1] + '-' + pad(+mm[2]) + '-' + pad(+mm[3]);
    }
    d.pricing_date = dt('預期定價日');
    d.listing_date = dt('預期H股將於') || dt('預期H股於') || dt('預期H股在聯交所開始買賣') || dt('開始在聯交所買賣') || dt('開始買賣');

    mm = /香港公開發售[^\n]{0,120}?佔\s*全球發售項下初步可供認購發售股份[^\n]{0,20}?約\s*([\d.]+)%/.exec(F);
    if (mm) d.hk_ratio = fnum(mm[1]);
    mm = /增加至\s*[\d,]+\s*股發售股份，佔\s*全球發售項下初步可供認購發售股份數目約\s*([\d.]+)%/.exec(F);
    if (mm) d.hk_ratio_max = fnum(mm[1]);

    d.star_cornerstones = matchList(F, STAR_CORNERSTONES);
    var sec = null;
    for (i = 0; i < HOT_SECTORS.length; i++) { if (HOT_SECTORS[i][1].some(function (k) { return F.indexOf(k) >= 0; })) { sec = HOT_SECTORS[i][0]; break; } }
    if (sec == null) for (i = 0; i < COLD_SECTORS.length; i++) { if (COLD_SECTORS[i][1].some(function (k) { return F.indexOf(k) >= 0; })) { sec = COLD_SECTORS[i][0]; break; } }
    d.sector = sec;
    d.has_oldshares = /銷售股份/.test(F) && !/並無銷售股份/.test(F);
    d.lockup6m = /六(?:個)?月|6個月/.test(F);
    return d;
  }

  function parseResult(text) {
    var d = {};
    var F = flat(normCjk(text)), mm;
    mm = /最終發售價\s*[：:]\s*每股H股([\d,]+\.?\d*)\s*港元/.exec(F);
    if (mm) d.final_price = fnum(mm[1]);
    mm = /股份代號\s*[：:]\s*(\d{3,5})/.exec(F);
    if (mm) d.code = ('00000' + mm[1]).slice(-5);

    var ms = []; var reLvl = /認購水平\s*([\d,]+\.?\d*)\s*倍/g, xm;
    while ((xm = reLvl.exec(F)) !== null) ms.push(fnum(xm[1]));
    if (ms.length >= 1) d.hk_oversub = ms[0];
    if (ms.length >= 2) d.intl_oversub = ms[1];

    mm = /有效申請數目\s*([\d,]+)/.exec(F); if (mm) d.valid_apps = inum(mm[1]);
    mm = /成功申請數目\s*([\d,]+)/.exec(F); if (mm) d.success_apps = inum(mm[1]);

    [['offer_shares', /全球發售[一-龥]{0,8}發售股份數目\s*[：:]\s*([\d,]+)/],
     ['hk_shares', /香港發售股份數目\s*[：:]\s*([\d,]+)/],
     ['intl_shares', /國際發售股份數目\s*[：:]\s*([\d,]+)/]]
      .forEach(function (kv) {
        var x = kv[1].exec(F);
        if (x) d[kv[0]] = inum(x[1]);
      });

    var totPats = [/上市時已發行股份數目\s*[：:]?\s*([\d,]{6,})/,
                   /上市後已發行股份數目[^0-9]{0,40}?([\d,]{6,})/,
                   /已發行股份數目（於任何超額配股權行使之前）[^0-9]{0,20}?([\d,]{6,})/];
    for (var i = 0; i < totPats.length; i++) { mm = totPats[i].exec(F); if (mm) { d.total_shares = inum(mm[1]); break; } }
    mm = /預期市值\s*([\d,]+\.?\d*)\s*百萬港元/.exec(F); if (mm) d.mktcap_m = fnum(mm[1]);
    mm = /發售價範圍\s*([\d,]+\.?\d*)\s*港元\s*[—\-~至]\s*([\d,]+\.?\d*)\s*港元/.exec(F);
    if (mm) { d.range_floor = fnum(mm[1]); d.range_cap = fnum(mm[2]); }
    mm = /(?:上市時的市值將約為|市值將約為|市值約為)\s*([\d,]+\.?\d*)\s*億港元/.exec(F); if (mm) d.mktcap_yi = fnum(mm[1]);
    mm = /發售價\s*[：:]?\s*每股H股([\d,]+\.?\d*)\s*港元/.exec(F);
    if (mm && d.final_price == null) d.final_price = fnum(mm[1]);
    return d;
  }

  /* --------------------------------------------------------------- 评分 */
  // 港股通纳入前提是恒生综合指数成份股；小型股准入线按恒生指数公司动态调整（非固定100亿），近期约93.03亿。
  var CONNECT_THRESHOLD = 93.03e8;
  var CONNECT_THRESHOLD_OVERRIDE = {};
  var DIMS = [
    ['issuer', '发行人与保荐人', 0.15],
    ['cornerstone', '基石与锁仓结构', 0.15],
    ['heat', '市场热度与情绪', 0.15],
    ['institution', '机构认可度', 0.10],
    ['valuation', '估值与定价', 0.15],
    ['structure', '筹码与发售结构', 0.10],
    ['funding', '资金与档期冲突', 0.10],
    ['connect', '入通预期', 0.10]
  ];

  function scoreStock(rec, concurrentCount) {
    var o = Object.assign({}, (rec.offer || {}));
    var r = rec.result || {};
    if (!o.price_floor && r.range_floor) o.price_floor = r.range_floor;
    if (!o.price_cap && r.range_cap) o.price_cap = r.range_cap;
    var basis = {};

    var name = (rec.name || '') + (o.company || '');
    var cap = o.price_cap;
    var shares = o.offer_shares || r.offer_shares;
    var fp0 = r.final_price;
    // 募资额以最终定价为准；未定价才用上限价估算并标注
    var unitPrice = fp0 != null ? fp0 : cap;
    var fundsEstimated = fp0 == null;
    var funds = (unitPrice != null && shares != null) ? unitPrice * shares : null;
    var isB = /－Ｂ|-B$|Ｂ$/.test(name);
    var isP = /－Ｐ|-P$/.test(rec.name || '');
    var sp = o.sponsor || '';
    var tier = sponsorTier(sp);
    var margin = rec.margin || {};
    var mTimes = margin.times;

    // 1 发行人与保荐人
    var s1 = 50, p1 = [];
    if (tier === '一线') { s1 += 18; p1.push('一线保荐人 ' + sp); }
    else if (tier === '二线') { s1 += 8; p1.push('二线保荐人 ' + sp); }
    else if (sp) { p1.push('保荐人 ' + sp + '（中小投行，定价与护盘能力待观察）'); }
    else { p1.push('保荐人未从公告正文识别（多为封面 logo，需人工核对）'); }
    if (funds != null) {
      var yi = funds / 1e8;
      if (yi >= 20) s1 += 16; else if (yi >= 10) s1 += 10; else if (yi >= 5) s1 += 6; else if (yi >= 2) s1 += 2;
      p1.push((fundsEstimated ? '募资规模（按上限价估算）' : '募资规模') + '约 ' + yi.toFixed(1) + ' 亿港元');
    } else p1.push('募资规模数据缺失');
    if (isB) { s1 -= 6; p1.push('未盈利生物科技（-B），基本面不确定性偏高'); }
    if (isP) { s1 -= 3; p1.push('特专科技（-P），适用 18C 章节'); }
    s1 = clamp(s1, 30, 94); basis.issuer = p1.join('；');

    // 2 基石与锁仓
    var s2 = 48, p2 = [];
    var stars = o.star_cornerstones || [];
    var hasCs = !!o.cornerstone;
    var csRatio = o.cs_ratio_pct;  // 基石占发售股份比例（%）
    if (hasCs) {
      if (csRatio != null) {
        if (csRatio >= 40) { s2 += 18; p2.push('厚基石：占发售股份约 ' + Math.round(csRatio) + '%，长线锁仓充分'); }
        else if (csRatio >= 25) { s2 += 14; p2.push('基石占发售股份约 ' + Math.round(csRatio) + '%，锁仓较充分'); }
        else if (csRatio >= 10) { s2 += 9; p2.push('基石占发售股份约 ' + Math.round(csRatio) + '%，有一定托底'); }
        else { s2 += 4; p2.push('薄基石：仅占发售股份约 ' + Math.round(csRatio || 0) + '%，托底有限'); }
      } else { s2 += 6; p2.push('已引入基石投资者'); }
      if (stars.length >= 3) { s2 += 14; p2.push('含 ' + stars.length + ' 家明星基石（' + stars.slice(0, 4).join('、') + '）'); }
      else if (stars.length) { s2 += 9; p2.push('含明星基石（' + stars.slice(0, 3).join('、') + '）'); }
      else if (csRatio == null) { s2 += 2; p2.push('基石名单未识别出知名机构'); }
    } else { s2 -= 10; p2.push('未引入基石投资者，缺少长线锁仓资金托底'); }
    if (o.has_oldshares) { s2 -= 8; p2.push('含销售股份（老股套现），上市后抛压风险偏高'); }
    if (o.lockup6m && hasCs) { s2 += 4; p2.push('基石设有约 6 个月锁定期'); }
    s2 = clamp(s2, 25, 96); basis.cornerstone = p2.join('；');

    // 3 热度
    var s3 = null, p3 = [];
    var finalOversub = r.hk_oversub;  // 已公布配发结果后的最终公开发售超购
    if (finalOversub) {
      // 已上市/已公布配发：以最终公开发售超购定档（权威），孖展仅留档参考
      var x = finalOversub;
      s3 = x > 1000 ? 98 : x > 300 ? 92 : x > 100 ? 85 : x > 50 ? 77 : x > 15 ? 67 : x > 5 ? 56 : 40;
      if (r.oversub_preliminary) p3.push('公开发售超购约 ' + Math.round(x) + ' 倍（市场初步口径，配发结果公告待出）');
      else p3.push('公开发售最终超购 ' + x.toFixed(1) + ' 倍（已公布配发结果）');
      if (r.valid_apps) p3.push('有效申请约 ' + fmt(r.valid_apps) + ' 份');
    }
    if (mTimes != null && !finalOversub) {
      if (mTimes > 1000) s3 = 98; else if (mTimes > 300) s3 = 92; else if (mTimes > 100) s3 = 85;
      else if (mTimes > 50) s3 = 77; else if (mTimes > 15) s3 = 67; else if (mTimes > 5) s3 = 56;
      else if (mTimes >= 1) s3 = 46; else s3 = 36;
      p3.push('实时孖展超购约 ' + Math.round(mTimes) + ' 倍（' + (margin.source || '智通财经《新股孖展统计》') + ' ' + (margin.date || '').slice(0, 16) + '）');
      var br = margin.brokers || {};
      var keys = Object.keys(br);
      if (keys.length) {
        var top = keys.map(function (k) { return [k, br[k]]; }).sort(function (a, b) { return b[1] - a[1]; }).slice(0, 4);
        p3.push('借出主力：' + top.map(function (x) { return x[0] + ' ' + x[1].toFixed(2) + ' 億'; }).join('、'));
        if (margin.other_yi) p3.push('其余券商合计 ' + Number(margin.other_yi).toFixed(2) + ' 億');
      }
    }
    if (s3 == null) {
      var hr = o.hk_ratio;
      if (hr == null) { s3 = 60; p3.push('招股进行中，暂无认购数据，按中性处理'); }
      else if (hr <= 10) { s3 = 70; p3.push('香港公开发售初始占比仅 ' + hr.toFixed(1) + '%，货量小易触发抢筹'); }
      else if (hr <= 15) { s3 = 62; p3.push('香港公开发售占比 ' + hr.toFixed(1) + '%'); }
      else { s3 = 54; p3.push('香港公开发售占比达 ' + hr.toFixed(1) + '%，初始货量偏多'); }
    }
    s3 = clamp(s3, 30, 100); basis.heat = p3.join('；');

    // 4 机构认可
    var s4 = 50, p4 = [];
    if (r.intl_oversub != null) {
      var io = r.intl_oversub;
      if (io >= 10) s4 += 26; else if (io >= 5) s4 += 17; else if (io >= 2) s4 += 8; else s4 -= 8;
      p4.push('国际配售认购 ' + io.toFixed(1) + ' 倍');
    } else p4.push(r.final_price != null ? '国际配售认购倍数未披露（配发结果未单列）' : '国际配售倍数招股阶段不公布，待上市前配发结果披露');
    if (o.greenshoe) { s4 += 10; p4.push('设超额配股权（绿鞋）'); }
    else { s4 -= 6; p4.push('无绿鞋，缺少上市后护盘机制'); }
    if (o.stabilizing) { s4 += 6; p4.push('稳定价格操作人 ' + o.stabilizing); }
    s4 = clamp(s4, 25, 96); basis.institution = p4.join('；');

    // 5 估值定价
    var s5 = 62, p5 = [];
    var fp = r.final_price;
    if (cap != null && o.price_floor != null) {
      var w = (cap - o.price_floor) / o.price_floor;
      if (w <= 0.03) { s5 = 80; p5.push('招股价区间仅 ' + (w * 100).toFixed(1) + '%，定价信心较足'); }
      else if (w <= 0.08) { s5 = 73; p5.push('招股价区间 ' + (w * 100).toFixed(1) + '%，较窄'); }
      else if (w <= 0.15) { s5 = 65; p5.push('招股价区间 ' + (w * 100).toFixed(1) + '%'); }
      else { s5 = 56; p5.push('招股价区间宽达 ' + (w * 100).toFixed(1) + '%，定价不确定'); }
    } else if (cap != null) p5.push('仅披露最高发售价 ' + cap.toFixed(2) + ' 港元');
    if (fp != null && o.price_floor != null && cap != null) {
      if (fp <= o.price_floor + 1e-9) { s5 += 8; p5.push('最终下限定价 ' + fp.toFixed(2) + ' 港元，为二级留出安全垫'); }
      else if (fp >= cap - 1e-9) { s5 -= 6; p5.push('最终上限定价 ' + fp.toFixed(2) + ' 港元，二级空间被压缩'); }
      else {
        var pos = (fp - o.price_floor) / (cap - o.price_floor);
        if (pos <= 0.32) { s5 += 5; p5.push('最终定价 ' + fp.toFixed(2) + ' 港元，落在区间偏下（约 ' + Math.round(pos * 100) + '% 分位），留有一定安全垫'); }
        else if (pos >= 0.68) { s5 -= 3; p5.push('最终定价 ' + fp.toFixed(2) + ' 港元，落在区间偏上（约 ' + Math.round(pos * 100) + '% 分位）'); }
        else p5.push('最终定价 ' + fp.toFixed(2) + ' 港元，落在区间中段（约 ' + Math.round(pos * 100) + '% 分位）');
      }
    }
    if (o.price_min != null && o.price_floor != null && o.price_min < o.price_floor) { s5 -= 8; p5.push('留有发售价下调后门，下限可至 ' + o.price_min.toFixed(2) + ' 港元'); }
    var entryPx = fp != null ? fp : cap;
    if (entryPx != null && o.lot != null) {
      var entry = o.lot * entryPx * 1.01008;
      p5.push('一手入场费约 ' + fmt(Math.round(entry)) + ' 港元' + (fp != null ? '' : '（按上限价冻结）'));
      if (entry <= 3000) s5 += 6; else if (entry <= 8000) s5 += 2; else if (entry > 20000) s5 -= 6;
    }
    s5 = clamp(s5, 32, 94); basis.valuation = p5.length ? p5.join('；') : '定价信息有限';

    // 6 筹码结构
    var s6 = 58, p6 = [];
    var hr6 = o.hk_ratio;
    if (hr6 != null) {
      if (hr6 <= 10) { s6 += 8; p6.push('公开发售初始占比仅 ' + hr6.toFixed(1) + '%（机制尚未回拨时），货量小'); }
      else if (hr6 >= 15) { s6 -= 6; p6.push('公开发售初始占比 ' + hr6.toFixed(1) + '%，散户货量偏多'); }
      else p6.push('公开发售初始占比 ' + hr6.toFixed(1) + '%');
    }
    if (o.mechanism_b) { s6 += 6; p6.push('机制B：公开发售比例固定、不回拨，机构锁筹'); }
    else if (o.hk_ratio_max != null) { s6 -= 3; p6.push('机制A：最高可回拨至 ' + Math.round(o.hk_ratio_max) + '%，热度过高时散户货量放大'); }
    if (o.greenshoe) { s6 += 6; p6.push('有绿鞋'); }
    if (o.has_oldshares) { s6 -= 6; p6.push('含老股销售'); }
    var coldNames = COLD_SECTORS.map(function (x) { return x[0]; });
    if (coldNames.indexOf(o.sector) >= 0) { s6 -= 4; p6.push('所属赛道偏冷（' + o.sector + '）'); }
    else if (o.sector) p6.push('所属赛道：' + o.sector);
    s6 = clamp(s6, 30, 92); basis.structure = p6.length ? p6.join('；') : '发售结构信息有限';

    // 7 资金档期
    var n = concurrentCount, s7;
    if (n <= 1) s7 = 92; else if (n === 2) s7 = 80; else if (n === 3) s7 = 68; else if (n === 4) s7 = 58; else s7 = 46;
    basis.funding = '同期在招新股约 ' + n + ' 只，孖展额度与资金' + (n <= 2 ? '集中，冲突小' : (n <= 4 ? '略有摊薄' : '被明显摊薄'));

    // 8 入通
    var s8, e8;
    var estMc = null;
    if (r.mktcap_yi) estMc = r.mktcap_yi * 1e8;
    else if (r.mktcap_m) estMc = r.mktcap_m * 1e6;
    else if (r.total_shares && (r.final_price != null || cap != null)) estMc = r.total_shares * (r.final_price != null ? r.final_price : cap);
    var TH = CONNECT_THRESHOLD_OVERRIDE[String(rec.code == null ? '' : rec.code).padStart(5, '0')] || CONNECT_THRESHOLD;
    if (estMc) {
      var up = Math.max(TH / estMc - 1, 0);
      if (up <= 0) { s8 = 84; e8 = '估算上市市值约 ' + (estMc / 1e8).toFixed(1) + ' 亿港元，已越过港股通市值门槛（约 ' + (TH / 1e8) + ' 亿）'; }
      else if (up <= 0.4) { s8 = 70; e8 = '估算上市市值约 ' + (estMc / 1e8).toFixed(1) + ' 亿港元；港股通门槛约 ' + (TH / 1e8) + ' 亿，需较发行价再涨约 ' + (up * 100).toFixed(0) + '% 方接近线'; }
      else if (up <= 1.5) { s8 = 56; e8 = '估算上市市值约 ' + (estMc / 1e8).toFixed(1) + ' 亿港元；港股通门槛约 ' + (TH / 1e8) + ' 亿，需较发行价上涨约 ' + (up * 100).toFixed(0) + '% 才有机会'; }
      else if (up <= 4) { s8 = 44; e8 = '估算上市市值约 ' + (estMc / 1e8).toFixed(1) + ' 亿港元，距港股通门槛（约 ' + (TH / 1e8) + ' 亿）需上涨约 ' + (up * 100).toFixed(0) + '%，短期入通难度大'; }
      else { s8 = 34; e8 = '估算上市市值仅约 ' + (estMc / 1e8).toFixed(1) + ' 亿港元，不足港股通门槛（约 ' + (TH / 1e8) + ' 亿）的三分之一，入通希望渺茫'; }
    } else if (funds == null) { s8 = 50; e8 = '规模数据缺失，入通预期按中性处理'; }
    else {
      var y2 = funds / 1e8;
      if (y2 >= 30) s8 = 74; else if (y2 >= 15) s8 = 64; else if (y2 >= 5) s8 = 54; else if (y2 >= 2) s8 = 45; else s8 = 36;
      e8 = '发行规模约 ' + y2.toFixed(1) + ' 亿港元，尚缺上市市值；港股通门槛约 ' + (TH / 1e8) + ' 亿港元，按规模看 ' + (y2 >= 15 ? '较有希望' : (y2 >= 5 ? '仍有距离' : '差距明显'));
    }
    s8 = clamp(s8, 30, 90); basis.connect = e8;

    var scores = { issuer: s1, cornerstone: s2, heat: s3, institution: s4, valuation: s5, structure: s6, funding: s7, connect: s8 };
    // 用「整数权重加权和 / 100」求 total：维度分与权重×100 均为整数，避免浮点逐项连加在
    // V8/CPython 上的最低位分歧（57.650…0056 vs 57.649…9985），再交给 roundLikePy 做 half-to-even。
    var pyKeyOrder = ['issuer', 'cornerstone', 'heat', 'institution', 'valuation', 'structure', 'funding', 'connect'];
    var wMap = {}; DIMS.forEach(function (kv) { wMap[kv[0]] = Math.round(kv[2] * 100); });
    var intSum = 0;
    for (var di = 0; di < pyKeyOrder.length; di++) intSum += scores[pyKeyOrder[di]] * wMap[pyKeyOrder[di]];
    var total = roundLikePy(intSum / 100, 1);
    return [scores, basis, total];
  }

  function crowdOf(rec, total) {
    var o = rec.offer || {}, r = rec.result || {}, margin = rec.margin || {};
    var pen = 0, tags = [];
    var hx = null;
    if (r.hk_oversub) hx = r.hk_oversub;
    else if (margin.times != null) hx = margin.times;
    if (hx != null) {
      if (hx > 2000) { pen += 14; tags.push('超购 >2000×，一手中签率极低'); }
      else if (hx > 1000) { pen += 11; tags.push('超购 >1000×，中签率很低'); }
      else if (hx > 500) { pen += 8; tags.push('超购 >500×，申购拥挤'); }
      else if (hx > 200) { pen += 5; tags.push('超购 >200×，偏向拥挤'); }
      else if (hx > 100) { pen += 3; tags.push('超购 >100×，开始拥挤'); }
    }
    var cap = r.final_price != null ? r.final_price : o.price_cap;
    if (cap != null && o.lot != null) {
      var fee = o.lot * cap * 1.01008;
      if (fee > 20000) { pen += 6; tags.push('入场费 >2 万港元，占用资金偏多'); }
      else if (fee > 10000) { pen += 3; tags.push('入场费 >1 万港元'); }
    }
    var n = rec.concurrent || 0;
    if (n >= 5) { pen += 5; tags.push('同期在招 ≥5 只，资金摊薄明显'); }
    else if (n >= 4) { pen += 3; tags.push('同期在招 ≥4 只'); }
    if (o.price_floor != null && cap != null) {
      var w = (cap - o.price_floor) / o.price_floor;
      if (w > 0.20) { pen += 3; tags.push('招股价区间 >20%，定价不确定'); }
    }
    pen = Math.min(pen, 30);
    // 复刻 Python：total 已是 round(…,1) 的值，entry = round(max(total-pen,0),1)
    var entry = roundLikePy(Math.max(total - pen, 0), 1);
    return [entry, pen, tags];
  }

  function lightOf(total, entry, pen) {
    if (pen >= 8) return ['过热慎打', '当前过于拥挤（中签率低、资金效率差），建议降杠杆、只做小仓或等拥挤度回落。'];
    if (entry >= 60 && total >= 60) return ['积极可打', '成色与资金效率俱佳，可按计划申购，注意暗盘与首日止盈。'];
    if (entry >= 55) return ['可打', '性价比尚可，建议控制仓位、止损前置。'];
    if (entry >= 48) return ['观望', '优势不足或偏拥挤，可小额试水或放弃。'];
    return ['回避', '成色与拥挤度均不支持，建议把额度留给更优标的。'];
  }
  function verdictOf(t) {
    if (t >= 70) return ['积极申购', '多个维度同时占优，可正常参与；仍建议按计划设置暗盘/首日止盈。'];
    if (t >= 55) return ['谨慎申购', '有亮点也有短板，通常由情绪或估值单点驱动；建议小仓位、控制杠杆，止损前置。'];
    if (t >= 40) return ['观望', '优势不足、风险偏多，参与性价比一般；可放弃或只做极小额试水。'];
    return ['建议回避', '结构或基本面存在硬伤，破发容错空间低；建议把额度留给更优标的。'];
  }

  return {
    BASE: BASE, SEARCH: SEARCH, QUAM_SEARCH: QUAM_SEARCH,
    DIMS: DIMS, BROKER_NAMES: BROKER_NAMES,
    classify: classify, parseOffer: parseOffer, parseResult: parseResult,
    sponsorTier: sponsorTier, scoreStock: scoreStock, crowdOf: crowdOf,
    lightOf: lightOf, verdictOf: verdictOf,
    fnum: fnum, inum: inum, flat: flat, fmt: fmt, clamp: clamp,
    annTs: annTs, parseDate: parseDate, pad: pad,
    FIRST_TIER_SPONSORS: FIRST_TIER_SPONSORS, SECOND_TIER_SPONSORS: SECOND_TIER_SPONSORS,
    HOT_SECTORS: HOT_SECTORS, COLD_SECTORS: COLD_SECTORS,
    _hfText: function (b) {
      b = (b || '').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&');
      return b.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim();
    },
    _subTimes: function (s) {
      s = s || '';
      var m = /([\d,]+\.?\d*)\s*倍/.exec(s);
      if (m) return fnum(m[1]);
      if (s.indexOf('未足額') >= 0 || s.indexOf('未足额') >= 0) return 0;
      if (s.indexOf('足額') >= 0 || s.indexOf('足额') >= 0 || s.indexOf('超購') >= 0 || s.indexOf('超购') >= 0) return 1;
      return null;
    }
  };
});'''

_RUNNER = r'''/*
 * 港股打新 · 浏览器端编排（ipo_runner.js）
 * 依赖 ipo_core.js（IPOENGINE）。浏览器中 pdf.js 通过全局 pdfjsLib 注入；
 * Node 校准时由调用方传入 fetch / pdfText 的实现。
 * 产出与 hk_ipo_data.json 同构的数据包，并新增每只标的的 signals（做盘信号）。
 * ==========================================================================*/
(function (root, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory(require('./ipo_core.js'));
  else root.IPORUNNER = factory(root.IPOENGINE);
})(typeof self !== 'undefined' ? self : this, function (E) {
  'use strict';

  var BASE = E.BASE, SEARCH = E.SEARCH, QUAM = E.QUAM_SEARCH;

  function pad(n) { return (n < 10 ? '0' : '') + n; }
  function fmt(d) { return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()); }
  function qs(o) {
    return Object.keys(o).map(function (k) { return k + '=' + o[k]; }).join('&');
  }
  function sleep(ms) { return new Promise(function (r) { setTimeout(r, ms); }); }

  async function jget(url, opt) {
    opt = opt || {};
    for (var i = 0; i < (opt.retries || 2); i++) {
      try {
        var ctrl = new AbortController();
        var to = setTimeout(function () { ctrl.abort(); }, opt.timeout || 40000);
        var r = await fetch(url, Object.assign({ signal: ctrl.signal }, opt.init || {}));
        clearTimeout(to);
        if (!r.ok) throw new Error('HTTP ' + r.status);
        return await r.json();
      } catch (e) {
        if (i === (opt.retries || 2) - 1) throw e;
        await sleep(900 * (i + 1));
      }
    }
  }

  /* ----------------------------------------------------- 港交所公告检索 */
  function searchUrl(p) {
    p = Object.assign({
      sortDir: '0', sortByOptions: 'DateTime', category: '0', market: 'SEHK',
      stockId: '-1', documentType: '-1', t1code: '-2', t2Gcode: '-2', t2code: '-2',
      rowRange: '400', lang: 'ZH'
    }, p || {});
    return SEARCH + '?' + qs(p);
  }

  async function fetchAnnouncements(days, onLog) {
    var today = new Date();
    var from = new Date(today.getTime() - days * 864e5);
    function ymd(d) { return d.getFullYear() + pad(d.getMonth() + 1) + pad(d.getDate()); }
    var url = searchUrl({
      t1code: '10000', t2Gcode: '5', t2code: '-2',
      fromDate: ymd(from), toDate: ymd(today), searchType: '1'
    });
    var j = await jget(url, { timeout: 40000 });
    var rows = typeof j.result === 'string' ? JSON.parse(j.result) : (j.result || []);
    return rows.map(function (r) {
      var title = (r.TITLE || r.LONG_TEXT || '').replace(/<[^>]+>/g, '').replace(/&amp;/g, '&').replace(/&#x2f;/gi, '/').replace(/&#\d+;/g, '').trim();
      return {
        code: (r.STOCK_CODE || '').split('<br/>')[0].trim(),
        name: (r.STOCK_NAME || '').split('<br/>')[0].trim(),
        title: title,
        date: r.DATE_TIME || '',
        link: r.FILE_LINK && r.FILE_LINK.charAt(0) === '/' ? BASE + r.FILE_LINK : r.FILE_LINK,
        newsId: r.NEWS_ID || ''
      };
    });
  }

  // 拉取「股權集中」官方警示（分类 t1=10000 t2G=7 t2=17300），近 days 天
  async function fetchConcentrationNotices(days, rowRange) {
    var today = new Date();
    var from = new Date(today.getTime() - days * 864e5);
    var url = searchUrl({ t1code: '10000', t2Gcode: '7', t2code: '17300', rowRange: String(rowRange || 300), lang: 'ZH' });
    url = url.replace(/from=[^&]*/, 'from=' + fmt(from)).replace(/to=[^&]*/, 'to=' + fmt(today));
    var j = await jget(url, { timeout: 40000 });
    var rows = typeof j.result === 'string' ? JSON.parse(j.result) : (j.result || []);
    var seen = {};
    var out = [];
    rows.forEach(function (r) {
      var code = r.STOCK_CODE || '';
      var key = code + '|' + (r.DATE_TIME || '');
      if (seen[key]) return;
      seen[key] = 1;
      out.push({
        code: code, name: (r.STOCK_NAME || '').trim(), date: r.DATE_TIME || '',
        title: (r.LONG_TEXT || '').replace(/&amp;/g, '&'),
        link: r.FILE_LINK && r.FILE_LINK.charAt(0) === '/' ? BASE + r.FILE_LINK : r.FILE_LINK
      });
    });
    return out;
  }

  /* ----------------------------------------------------------- 华富检索 */
  async function quamSearch(keyword, limit) {
    var body = JSON.stringify({ keyword: keyword, limit: limit || 40 });
    var ctrl = new AbortController();
    var to = setTimeout(function () { ctrl.abort(); }, 40000);
    var r = await fetch(QUAM, {
      method: 'POST', signal: ctrl.signal,
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: body
    });
    clearTimeout(to);
    if (r.status === 429) { await sleep(1500); var e = new Error('429'); e.code = 429; throw e; }
    var txt = await r.text();
    try { return JSON.parse(txt); } catch (e) { return { items: [] }; }
  }

  var MG_BLOCK = new RegExp(
    '([^\\s，。；:：（）()]{2,10}?)\\s*\\((\\d{5})\\)\\s*券商\\s*孖展\\(億港元\\)\\s*息率\\(%\\)' +
    '([\\s\\S]*?)共[:：]\\s*([\\d,.]+)\\s*集資額[:：]\\s*([\\d,.]+)\\s*認購[:：]\\s*([^\\s#]+)', 'g');

  async function fetchMarginHf(onLog) {
    var d = null;
    for (var i = 0; i < 4; i++) {
      try { d = await quamSearch('孖展', 60); break; }
      catch (e) { if (e.code === 429) { await sleep(2200); continue; } if (i === 3) throw e; await sleep(1200); }
    }
    var out = {};
    (d.items || []).forEach(function (a) {
      var dt = (a.published_at || '').slice(0, 10);
      var txt = E._hfText(a.body || '');
      var m;
      MG_BLOCK.lastIndex = 0;
      while ((m = MG_BLOCK.exec(txt)) !== null) {
        var name = m[1], code = m[2], rows = m[3], total = m[4], fund = m[5], sub = m[6];
        var br = {};
        var bm;
        var reBroker = /([一-龥A-Za-z]{2,6})\s+(\d+\.?\d*)\s+\d+\.?\d*/g;
        while ((bm = reBroker.exec(rows)) !== null) {
          var nm = bm[1], v = parseFloat(bm[2]);
          if (E.BROKER_NAMES.indexOf(nm) >= 0) br[nm] = Math.round(v * 10000) / 10000;
        }
        var og = /其他總和\s+([\d.]+)/.exec(rows);
        var prev = out[code];
        if (prev && (prev.date || '') >= dt) continue;
        var tot = Math.round(parseFloat(total.replace(/,/g, '')) * 10000) / 10000;
        out[code] = {
          source: '华富财经《新股情報》', name: name, date: dt,
          times: E._subTimes(sub), amount_yi: tot, total_yi: tot, fund_yi: fund,
          sub_raw: sub, brokers: br, n_brokers: Object.keys(br).length,
          other_yi: og ? Math.round(parseFloat(og[1]) * 10000) / 10000 : null,
          article_id: a.id || '', url: (a.url || (a.id ? 'https://www.quamnet.com/newsdetail/' + a.id : ''))
        };
      }
    });
    return out;
  }

  // 暗盘/爆炒稿：返回 {code:[{date,title,url,kind}]}
  async function fetchHypeArticles(onLog) {
    var kws = ['暗盤', '炒高', '爆炒', '首日'];
    var byCode = {};
    for (var ki = 0; ki < kws.length; ki++) {
      var d = null;
      for (var i = 0; i < 3; i++) {
        try { d = await quamSearch(kws[ki], 40); break; }
        catch (e) { if (e.code === 429) { await sleep(1500); continue; } await sleep(450); }
      }
      await sleep(400);
      (d && d.items || []).forEach(function (a) {
        var title = E._hfText(a.title || '');
        var body = E._hfText(a.body || '').slice(0, 500);
        var codeM = /\((\d{4,5})\)/.exec(title + ' ' + body) || /(\d{4,5})/.exec(title);
        if (!codeM) return;
        var code = ('00000' + codeM[1]).slice(-5);
        if (!/新股情報|暗盤|炒高|爆炒|首日|升|跌/.test(title)) return;
        (byCode[code] = byCode[code] || []).push({
          date: (a.published_at || '').slice(0, 10),
          title: title.slice(0, 48),
          url: a.url || (a.id ? 'https://www.quamnet.com/newsdetail/' + a.id : ''),
          kw: kws[ki]
        });
      });
    }
    return byCode;
  }

  /* ----------------------------------------------------------- 做盘信号 */
  // 关键词（中性描述，不做定罪）
  var RUMOR_KWS = ['莊家', '廚師', '炒家', '妖股', '殼股'];
  async function fetchRumorMentions(onLog) {
    var byCode = {};
    for (var ki = 0; ki < RUMOR_KWS.length; ki++) {
      var d = null;
      for (var i = 0; i < 3; i++) {
        try { d = await quamSearch(RUMOR_KWS[ki], 20); break; }
        catch (e) { if (e.code === 429) { await sleep(1500); continue; } await sleep(450); }
      }
      await sleep(350);
      (d && d.items || []).forEach(function (a) {
        var title = E._hfText(a.title || '');
        var body = E._hfText(a.body || '').slice(0, 600);
        var text = title + ' ' + body;
        var codeM = /\((\d{4,5})\)/.exec(text) || /\b(\d{4,5})\b/.exec(text);
        var code = codeM ? ('00000' + codeM[1]).slice(-5) : null;
        var hit = RUMOR_KWS.filter(function (k) { return text.indexOf(k) >= 0; });
        if (!hit.length || !code) return;
        (byCode[code] = byCode[code] || []).push({
          date: (a.published_at || '').slice(0, 10),
          title: title.slice(0, 46),
          url: a.url || (a.id ? 'https://www.quamnet.com/newsdetail/' + a.id : ''),
          kws: hit.slice(0, 3)
        });
      });
    }
    return byCode;
  }

  /* ------------------------------------------------- 东财全网舆情检索 */
  // 东方财富全网搜索：股吧散户帖(gubaArticle) + 财经号自媒体(article)，
  // 本地按炒作关键词过滤，作为「做盘/炒作」舆情维度的一支（含作者与原文链接）。
  var EM_SEARCH = 'https://search-api-web.eastmoney.com/search/jsonp?cb=&param=';
  function _cleanEm(t) {
    return (t || '').replace(/<[^>]+>/g, '').replace(/&amp;/g, '&').replace(/&quot;/g, '"')
      .replace(/&nbsp;/g, ' ').replace(/&#\d+;/g, '').trim();
  }
  async function emSearch(keyword, type, size) {
    var param = { searchScope: 'default', sort: 'default', pageIndex: 1, pageSize: size || 10, preTag: '<em>', postTag: '</em>' };
    var body = {}; body[type] = param;
    var p = { uid: '', keyword: keyword, type: [type], client: 'web', clientType: 'web', clientVersion: 'curr', param: body };
    var url = EM_SEARCH + encodeURIComponent(JSON.stringify(p));
    var txt = await (await fetch(url, { headers: { 'Referer': 'https://so.eastmoney.com/', 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/124.0' } })).text();
    var j; try { j = JSON.parse(txt); } catch (e) { return []; }
    return ((j.result || {})[type]) || [];
  }
  var BUZZ_KWS = ['莊家','廚師','厨师','庄家','炒高','炒作','圍飛','围飞','貨源歸邊','货源归边','散貨','散货','暗盤','暗盘','妖股','啤殼','殼股','殼王','爆炒','坐庄','圍貨','围货','水鬼','頂頭鎚','顶头锤','爆升','炒上'];
  async function fetchEastmoneyBuzz(recs, onLog) {
    var byCode = {};
    await Promise.all(recs.map(async function (rec) {
      var code = String(rec.code || '').trim();
      var kw = (rec.name || '').replace(/[-－]\s*[ＢBPWSｂｐｗｓ]\s*$/, '').trim();
      if (!kw) return;
      var res = await Promise.all([
        emSearch(kw, 'gubaArticle', 10).catch(function () { return []; }),
        emSearch(kw, 'article', 8).catch(function () { return []; })
      ]);
      var hitG = [], hitA = [], now = Date.now();
      (res[0] || []).forEach(function (a) {
        var title = _cleanEm(a.title || '');
        var intro = _cleanEm(a.introduction || a.summary || '').slice(0, 120);
        var ts = Date.parse((a.date || '').replace(/-/g, '/'));
        if (isNaN(ts) || now - ts > 60 * 864e5) return;
        var kws = BUZZ_KWS.filter(function (k) { return (title + ' ' + intro).indexOf(k) >= 0; });
        hitG.push({ type: 'guba', level: kws.length >= 2 ? 'mid' : 'low', title: title.slice(0, 56),
          date: (a.date || '').slice(0, 10), url: 'https://guba.eastmoney.com/list,hk' + code + '.html',
          source: '东方财富股吧·个人发帖（点标题进入该股股吧自行核实）', kws: kws.slice(0, 3) });
      });
      (res[1] || []).forEach(function (a) {
        var title = _cleanEm(a.title || '');
        var body = _cleanEm(a.content || '').slice(0, 120);
        var ts = Date.parse((a.date || '').replace(/-/g, '/'));
        if (isNaN(ts) || now - ts > 90 * 864e5) return;
        var kws = BUZZ_KWS.filter(function (k) { return (title + ' ' + body).indexOf(k) >= 0; });
        if (!kws.length) return;
        hitA.push({ type: 'buzz', level: kws.length >= 2 ? 'mid' : 'low', title: title.slice(0, 56),
          date: (a.date || '').slice(0, 10), url: a.url || '', source: '东方财富·财经号' + (a.nickname ? '「' + a.nickname + '」' : ''), kws: kws.slice(0, 3) });
      });
      var hit = hitG.slice(0, 3).concat(hitA.slice(0, 3));
      var seenT = {};
      hit = hit.filter(function (x) { if (seenT[x.title]) return false; seenT[x.title] = 1; return true; });
      if (hit.length) byCode[code] = hit;
    }));
    if (onLog) onLog('东财全网舆情检索完成，命中 ' + Object.keys(byCode).length + ' 只');
    return byCode;
  }

  /* ============== 公开讨论 Top5（多渠道：股吧 + 财经号 + 华富稿，真实可点） ============== */
  // 繁体名 -> 公开媒体常用简体/别名词（东财等简体渠道按简体名收录，繁体会漏检）
  var DISC_ALIAS = {
    '03671':['优艾智合','优艾智合机器人'], '03917':['昆仑新材','昆仑新能源材料'],
    '06155':['曦华科技'], '09875':['瑶芯微'], '03257':['精实测控'], '06678':['芯天下'],
    '06800':['晶存科技','存储黑马'], '09941':['先通医药','先通医药-B','核药第一股'], '00977':['酷芯'], '02437':['坦博尔','坦博尔控股'],
    '07682':['保济元和','保济元和TCM','保济丸','保济元'], '03275':['微亿智造'], '02681':['宏芯宇'],
    '03364':['袁记食品','袁记云饺','饺子第一股'], '02206':['新荷花'], '09917':['登临科技','登临科技-P'],
    '03707':['贝斯特材','贝斯特'], '06935':['国星宇航'], '07672':['芯德半导体','芯德'], '02065':['一微科技']
  };
  // 股吧散户帖相关语境（股吧讨论多用暗语、标题常不含公司名，故语境放宽）
  var DISC_GB_RE = /招股|申购|打新|孖展|超购|超額|中签|暗盘|暗盤|首日|破发|基石|绿鞋|綠鞋|回拨|配发|定价|认购|发行价|招股价|套牢|惡莊|恶庄|筹码|籌碼|仙股|跳水|换手|核药/;
  // 目标：给每只股票聚合最多 5 条真实、近期、相关的公开讨论，按相关度+时效打分排序；
  // 抓不到就返回空数组，由前端如实降级为“检索入口”，绝不编造帖子。
  function _discScore(title, intro, keys, code, ts) {
    var t = (title||'') + ' ' + (intro||'');
    var sc = 0;
    if (keys.some(function(k){return t.indexOf(k)>=0;})) sc += 8;  // 命中公司任一名称
    if (t.indexOf(code) >= 0) sc += 8;                             // 命中股票代码
    if (/招股|申购|打新|孖展|超购|超额认购|超额|中签|暗盘|暗盤|首日|基石|绿鞋|綠鞋|保荐|保薦|回拨|定价|破发|上市|聆讯|递表|挂牌/.test(t)) sc += 4;
    if (/超购|超購|孖展|倍/.test(t)) sc += 1;
    var days = ts ? (Date.now() - ts) / 864e5 : 999;
    if (days <= 3) sc += 5; else if (days <= 7) sc += 3; else if (days <= 15) sc += 1.5; else if (days <= 30) sc += 0.5;
    return sc;
  }
  async function fetchDiscussions(recs, ctx, onLog) {
    var byCode = {};
    await Promise.all(recs.map(async function (rec) {
      var code = String(rec.code || '').padStart(5, '0');
      var rawName = (rec.name || '').replace(/[-－]\s*[ＢBPWSｂｐｗｓ]\s*$/, '').trim();
      if (!rawName) return;
      var keys = [rawName].concat(DISC_ALIAS[code] || []);
      var seenK = {}, uniqKeys = [];
      keys.forEach(function(k){ if(k && !seenK[k]){seenK[k]=1;uniqKeys.push(k);} });
      keys = uniqKeys;
      var pool = [];
      var seenUrl = {};
      function push(it) {
        var key = (it.url || '') + '|' + (it.title || '');
        if (!it.title || seenUrl[key]) return;
        seenUrl[key] = 1; pool.push(it);
      }
      // 1) 东方财富股吧散户帖 + 财经号（已验证可用）。多关键词依次回退：
      //    先用主名/简体别名，命中不足再用短核心词，合并去重，凑满即停，控制请求数。
      var queryList = [];
      if (DISC_ALIAS[code] && DISC_ALIAS[code][0]) queryList.push(DISC_ALIAS[code][0]);
      queryList.push(rawName);
      if (code) queryList.push(code);
      (DISC_ALIAS[code] || []).slice(1).forEach(function(k){ if(queryList.indexOf(k)<0) queryList.push(k); });
      var qSeen = {}, queries = [];
      queryList.forEach(function(q){ if(q && !qSeen[q]){qSeen[q]=1;queries.push(q);} });
      function ingestEm(g, art) {
        (g || []).forEach(function (a) {
          var title = _cleanEm(a.title || '');
          var intro = _cleanEm(a.introduction || a.summary || a.content || '').slice(0, 140);
          var ts = Date.parse((a.date || '').replace(/-/g, '/'));
          var days = isNaN(ts) ? 999 : (Date.now() - ts) / 864e5;
          if (days > 60) return;
          var aliasHit = keys.some(function(k){return title.indexOf(k) >= 0;}) || title.indexOf(code) >= 0;
          if (!aliasHit || !DISC_GB_RE.test(title + ' ' + intro)) return;
          var bar = _cleanEm(a.gubaName || '');
          var selfName = keys.some(function(k){return bar.indexOf(k.replace(/[-－].*$/, '')) >= 0;});
          push({ ch: '股吧', source: selfName ? ('东方财富股吧·' + bar) : '东方财富股吧·跨吧相关讨论', title: title.slice(0, 60), intro: intro,
                 date: (a.date || '').slice(0, 10), ts: isNaN(ts)?0:ts,
                 url: a.id ? ('https://guba.eastmoney.com/news,hk' + code + ',' + a.id + '.html')
                           : ('https://guba.eastmoney.com/list,hk' + code + '.html'),
                 sc: _discScore(title, intro, keys, code, isNaN(ts)?null:ts) });
        });
        (art || []).forEach(function (a) {
          var title = _cleanEm(a.title || '');
          var intro = _cleanEm(a.content || a.introduction || '').slice(0, 140);
          var ts = Date.parse((a.date || '').replace(/-/g, '/'));
          var days = isNaN(ts) ? 999 : (Date.now() - ts) / 864e5;
          if (days > 60) return;
          push({ ch: '财经号', source: '财经号' + (a.nickname ? '·' + _cleanEm(a.nickname) : ''), title: title.slice(0, 60),
                 intro: intro, date: (a.date || '').slice(0, 10), ts: isNaN(ts)?0:ts,
                 url: a.url || '', sc: _discScore(title, intro, keys, code, isNaN(ts)?null:ts) });
        });
      }
      // 多关键词回退：合并多源，凑满 5 条相关结果即提前停，避免无谓请求
      var IPO_RE = /招股|申购|打新|孖展|超购|超額|中签|暗盘|暗盤|首日|基石|绿鞋|綠鞋|保荐|保薦|回拨|破发|上市|聆讯|递表|挂牌|IPO|配发|定价/;
      function relevantCount() {
        return pool.filter(function (x) {
          var title = x.title || '';
          var headHit = keys.some(function(k){return title.indexOf(k)>=0;}) || title.indexOf(code) >= 0;
          return headHit && IPO_RE.test(title + ' ' + (x.intro||''));
        }).length;
      }
      try {
        for (var qi = 0; qi < queries.length && relevantCount() < 5; qi++) {
          var gq = await emSearch(queries[qi], 'gubaArticle', 12).catch(function(){return [];});
          await sleep(220);
          var aq = await emSearch(queries[qi], 'article', 12).catch(function(){return [];});
          ingestEm(gq, aq);
        }
      } catch (e) { /* 东财失败不致命 */ }
      // 2) 华富财经《新股情報》暗盘/首日稿（已在 ctx.hypeByCode）
      try {
        ((ctx && ctx.hypeByCode && ctx.hypeByCode[code]) || []).forEach(function (h) {
          var ts = h.date ? Date.parse(h.date.replace(/-/g,'/')) : 0;
          push({ ch: '华富', source: '华富财经《新股情報》', title: h.title, intro: '',
                 date: h.date || '', ts: ts||0, url: h.url || '',
                 sc: _discScore(h.title, '', keys, code, ts||null) + 2 });
        });
      } catch (e) {}
      // 3) 东财做盘舆情命中（ctx.buzzByCode，带庄家/爆炒关键词的讨论）
      try {
        ((ctx && ctx.buzzByCode && ctx.buzzByCode[code]) || []).forEach(function (b) {
          var ts = b.date ? Date.parse(b.date.replace(/-/g,'/')) : 0;
          push({ ch: '热议', source: b.source || '股吧热议', title: b.title, intro: (b.kws||[]).join('、'),
                 date: b.date || '', ts: ts||0, url: b.url || '',
                 sc: _discScore(b.title, (b.kws||[]).join(' '), keys, code, ts||null) + 1 });
        });
      } catch (e) {}
      // 相关性：标题必须命中公司任一名称/代码（防止“三江转债”这类同名噪声混入），
      // 摘要再作打新主题校验；打新主题已在打分中加权，相关财经稿自然靠前。
      // 分渠道过滤：股吧已在 ingestEm 用「别名命中 + 讨论语境」筛过；财经号要求名称命中 + IPO 主题
      pool = pool.filter(function (x) {
        var title = x.title || '';
        if (x.ch === '股吧' || x.ch === '热议' || x.ch === '华富') return true;
        var headHit = keys.some(function(k){return title.indexOf(k)>=0;}) || (title.indexOf(code) >= 0);
        if (!headHit) return false;
        var body = title + ' ' + (x.intro||'');
        var ipo = /招股|申购|打新|孖展|超购|超額|中签|暗盘|暗盤|首日|基石|绿鞋|綠鞋|保荐|保薦|回拨|破发|上市|聆讯|递表|挂牌|IPO|配发|定价/.test(body);
        return ipo || x.sc >= 12;
      });
      // 排序：保证股吧真实声音与财经号深度分析都有——先各取再合并凑满 5
      pool.sort(function (a, b) { return b.sc - a.sc || b.ts - a.ts; });
      var gbItems = pool.filter(function(x){return x.ch === '股吧';});
      var otherItems = pool.filter(function(x){return x.ch !== '股吧';});
      var merged = [], picked = {};
      function take(arr, n) { var c = 0; for (var i = 0; i < arr.length && c < n; i++) { if (!picked[arr[i].title]) { picked[arr[i].title] = 1; merged.push(arr[i]); c++; } } }
      take(gbItems, 2);
      for (var i2 = 0; i2 < otherItems.length && merged.length < 5; i2++) { if (!picked[otherItems[i2].title]) { picked[otherItems[i2].title] = 1; merged.push(otherItems[i2]); } }
      if (merged.length < 5) take(gbItems.slice(2), 5 - merged.length);
      var top = merged.slice(0, 5);
      if (top.length) byCode[code] = top;
    }));
    if (onLog) onLog('公开讨论 Top5 抓取完成，覆盖 ' + Object.keys(byCode).length + ' 只');
    return byCode;
  }

  /* ============== 打新套路 / 做盘逻辑规则库（数据驱动，逐条可核实） ============== */
  // 依据公开报道与监管案例归纳（升能集团单日暴跌98%、ZD Group 全包盘、香港证监会股权高度集中警示、
  // 机制B锁筹、大V“国配/兜底”杀猪盘等）。仅在该股自身招股书/配发数据命中时提示，并解释“为什么适用它”。
  // 返回 [{tag, level, title, why, guard}]，level: warn(风险) / note(中性) / good(相对安全)
  function playbookTips(rec) {
    var o = rec.offer || {}, r = rec.result || {}, tips = [];
    var funds = rec.funds_hkd || 0;
    var hkRatio = (o.hk_ratio != null ? o.hk_ratio : 10);
    var over = (r.hk_oversub != null) ? r.hk_oversub : ((rec.margin && rec.margin.times != null) ? rec.margin.times : null);
    var csPct = (o.cs_ratio_pct != null) ? o.cs_ratio_pct : (o.cornerstone ? (o.cs_ratio_pct||0) : 0);
    var lot = o.lot || 0, fee = o.entry_fee || 0;
    var overLabel = r.hk_oversub != null ? '最终公开发售超购' : '招股期孖展超购';

    // 1 机制B + 低公配：筹码集中、散户无回拨制衡（全包盘套路的制度土壤）
    if (o.mechanism_b && hkRatio <= 10) {
      tips.push({tag:'机制B锁筹', level:'warn',
        title:'机制B公开发售仅 ' + hkRatio + '% 且不设强制回拨，国际配售方掌握约 ' + (100-hkRatio) + '% 筹码',
        why:'公开报道的“全包盘”收割，正是利用机制B下限10%、不回拨的规则，由少数账户把持绝大多数筹码，散户难以用申购量制衡；上市后若货源归边，少量资金即可拉抬或砸盘。',
        guard:'看配发结果里的“认购人数/甲组乙组分布”与上市后首周成交额；成交额极小而涨幅巨大的，警惕拉高出货，不追高。'});
    }
    // 2 微型盘
    if (funds && funds < 3e8) {
      tips.push({tag:'微型盘', level:'warn',
        title:'本次募资上限约 ' + (funds/1e8).toFixed(2) + ' 亿港元，属微型新股',
        why:'香港证监会年内点名“股权高度集中”的17家公司，普遍是数亿市值、日成交极小的小盘，小资金就能撬动暴涨暴跌（如新吉奥房车被点名后四个交易日跌近40%）。',
        guard:'盘子越小越要控仓；只现金一手、不上孖展杠杆，暗盘/首日冲高即兑现，不留过夜。'});
    }
    // 3 无绿鞋 + 无基石：无护盘缓冲
    if (!o.greenshoe && !(o.cornerstone || csPct > 0)) {
      tips.push({tag:'无护栏', level:'warn',
        title:'无绿鞋（超额配股权）且无基石投资者',
        why:'破发时没有承销商稳价托盘，也没有基石锁仓减少流通盘；情绪一旦逆转缺少承接，首日常见高开低走。无锚状态下，最终超购倍数几乎是唯一的方向先行指标。',
        guard:'重点盯最终超购：显著不足额(<1×)或过热(>500×)都需谨慎；不重仓、不做孖展。'});
    }
    // 4 极端超购：情绪过热 / 拥挤
    if (over != null && over >= 300) {
      tips.push({tag:'情绪过热', level:'warn',
        title:overLabel + '约 ' + Math.round(over) + '×，认购极度拥挤',
        why:'万倍级超购是2026年狂热期标志，一手中签率被压到极低，中签者倾向暗盘抢跑，易现“暗盘爆炒、首日回落”。热度越高，押对的赔率反而下降。',
        guard:'用一手现金参与“彩票”，暗盘涨幅>30%兑现一半、>50%兑现大半，不把情绪当基本面。'});
    } else if (over != null && over < 1) {
      tips.push({tag:'认购不足', level:'warn',
        title:overLabel + '不足 1×（约 ' + Number(over).toFixed(2) + '×），认购未足额',
        why:'散户与机构需求清淡时，定价与上市初期表现更依赖国际配售与稳价人；若再叠加无绿鞋，破发概率上升。',
        guard:'不足额票原则上回避，除非基石/稳价人/保荐人组合特别强且估值明显便宜。'});
    } else if (over != null && over >= 15 && over < 100) {
      tips.push({tag:'回拨尴尬区', level:'note',
        title:overLabel + '约 ' + Math.round(over) + '×，落在约 15–100× 的“回拨尴尬区”',
        why:'机制A下这一区间通常触发回拨、公开发售占比上升，货多了但情绪又没到狂热，首日反而容易“高不成低不就”；是打新经验里胜率不稳定的区间。',
        guard:'结合基石成色与保荐人层级判断，不宜只因“有几十倍超购”就重仓。'});
    }
    // 5 老股套现
    if (o.has_oldshares) {
      tips.push({tag:'老股套现', level:'warn',
        title:'发售含销售股份（老股东卖旧股套现）',
        why:'并非全部募资进公司，老股东借上市离场意味着其对短期估值的判断偏谨慎；若叠加低公配，流通盘结构更需警惕。',
        guard:'看清楚旧股股东身份与锁定期；财务投资人/PE 集中退出的，别在暗盘追高。'});
    }
    // 6 大V“内部国配/兜底/分成”杀猪盘（恒常风险提示，不针对个股下定论）
    tips.push({tag:'防杀猪盘', level:'warn',
      title:'警惕“能拿内部国配份额 / 保本兜底 / 翻倍分成”的大V收费荐新',
      why:'公开案例（ZD Group、B类医药股等）显示，套路是：用“内部份额+兜底协议+赚了分成”诱导入金，暗盘破发后安抚“有护盘资金”，掩护庄家先出货；微信群/QQ群为封闭生态，无法核实。',
      guard:'正规公开发售人人可在券商App申购，不存在“付费才能拿到的散户份额”；凡承诺兜底、拉群带单、收益分成的，一律视为高风险，不转账、不签代持。'});
    // 7 入通拉高出货（针对临近门槛/小市值）
    if (funds && funds < 1.2e9) {
      tips.push({tag:'入通套路', level:'note',
        title:'警惕“冲刺入港股通后高位派发”的次新股剧本',
        why:'做盘团队常先拉升股价做高市值冲刺纳入港股通，再借南向资金接盘时出货；妖股往往在入通前后见顶，点名后迅速“打回原形”。',
        guard:'对“为入通而急涨”的次新股不追高；入通是流动性事件、不是基本面背书。'});
    }
    // 8 相对安全垫（正向提示，避免只吓唬人）
    var good = [];
    if (o.greenshoe) good.push('有绿鞋稳价');
    if (csPct >= 25) good.push('基石占比约' + Math.round(csPct) + '%');
    if ((o.cornerstone_names||[]).length) good.push('已引入基石(' + o.cornerstone_names.length + '家)');
    if (fee && fee <= 5000) good.push('入场费约' + fee.toLocaleString() + '港元、现金一手门槛低');
    if (good.length) {
      tips.push({tag:'相对安全垫', level:'good',
        title:'这只票相对有缓冲的地方：' + good.slice(0,3).join('、'),
        why:'绿鞋提供破发时的稳价买入，基石锁定部分流通盘并背书，低入场费让你能用亏得起的钱参与——但这些只降低短期波动，不保证不破发。',
        guard:'安全垫决定“能不能小仓位试”，最终仍以定价、超购与基本面为准，首日兑现为主。'});
    }
    return tips;
  }

  // 汇总一只标的的做盘信号（官方警示 + 暗盘/爆炒 + 传闻提及 + 保荐人历史警示）
  function structuralRiskSignals(rec) {
    var o = rec.offer || {}, r = rec.result || {}, out = [];
    var funds = rec.funds_hkd;
    var hkRatio = (o.hk_ratio != null ? o.hk_ratio : 10);
    var over = (r.hk_oversub != null) ? r.hk_oversub : ((rec.margin && rec.margin.times != null) ? rec.margin.times : null);
    var sps = String(o.sponsor || '').replace(/[（(](?:獨家|独家|聯席|联席)[)）]\s*$/, '').split(/[、，,；;]|聯席|联席/).map(function(x){return x.replace(/[（(]\s*$/, '').replace(/^\s*[)）]/, '').trim();}).filter(function(x){return x && !/^[（()）]+$/.test(x);});
    var small = sps.filter(function(x){ return (E.sponsorTier ? E.sponsorTier(x) : '') === '中小'; });
    if (funds != null) {
      if (funds < 2e8) out.push({level:'mid', kind:'小盘易控盘', text:'全球发售募资上限仅 '+(funds/1e8).toFixed(2)+' 亿港元，属于微型新股，少量资金即可显著影响股价。', src:'招股书·发售股数与发售价'});
      else if (funds < 5e8) out.push({level:'low', kind:'盘子偏小', text:'全球发售募资上限 '+(funds/1e8).toFixed(2)+' 亿港元，盘子偏小，流动性与波动需留意。', src:'招股书·发售股数与发售价'});
    }
    if (hkRatio != null && hkRatio <= 5) out.push({level:'mid', kind:'散户货少', text:'香港公开发售初始占比仅 '+hkRatio+'%，散户可获筹码少、筹码更集中，上市初期易被少量资金拉动。', src:'招股书·发售结构'+(o.mechanism_b?'（机制B不回拨）':'')});
    if (o.has_oldshares) out.push({level:'mid', kind:'老股套现', text:'发售含销售股份（老股东套现），并非全部为公司募资，早期股东有离场动机。', src:'招股书·发售股份类别'});
    if (over != null) {
      if (over >= 1000) out.push({level:'low', kind:'情绪过热', text:(r.hk_oversub!=null?'最终公开发售超购':'招股期孖展超购')+'约 '+Math.round(over)+'×，认购极度拥挤，一手中签率被压低、暗盘易现爆炒后回落。', src:r.hk_oversub!=null?'配发结果':'华富财经孖展'});
      else if (over < 1) out.push({level:'low', kind:'认购不足额', text:(r.hk_oversub!=null?'最终公开发售超购':'招股期孖展超购')+'不足 1×（约 '+Number(over).toFixed(2)+'×），需求清淡。', src:r.hk_oversub!=null?'配发结果':'华富财经孖展'});
    }
    if (sps.length && small.length === sps.length && !o.greenshoe) out.push({level:'low', kind:'无护盘缓冲', text:'保荐人不在头部名单，且未设超额配股权（绿鞋），破发时缺少承销商稳价缓冲。', src:'招股书·参与各方+超额配股权'});
    return out;
  }

  function buildSignals(rec, ctx) {
    var code = rec.code;
    var sigs = [];
    // 0 结构性风险特征（来自该股公告/配发数据，逐条可核实；type=structure 供前端分组）
    structuralRiskSignals(rec).forEach(function (z) {
      sigs.push({ level: z.level, type: 'structure', kind: z.kind, text: z.text, url: '', source: z.src });
    });
    // 1 官方：该股自身若在近窗口被点名（次新股情形）
    var ownConc = (ctx.concByCode[code] || []);
    ownConc.forEach(function (c) {
      sigs.push({ level: 'high', type: 'official', text: '港交所发布「股权高度集中」警示（' + (c.date || '').slice(0, 10) + '）', url: c.link, source: '港交所披露易' });
    });
    // 2 保荐人历史：同一保荐人既往项目里被点名过
    var sp = (rec.offer && rec.offer.sponsor) || '';
    if (sp) {
      var hitSp = ctx.sponsorConcentration[sp] || [];
      if (hitSp.length >= 2) {
        sigs.push({
          level: hitSp.length >= 4 ? 'high' : 'mid', type: 'sponsor',
          text: '保荐人「' + sp + '」近窗口有 ' + hitSp.length + ' 个项目被警示股权高度集中（' + hitSp.slice(0, 3).join('、') + '）',
          url: '', source: '港交所披露易·历史项目'
        });
      }
    }
    // 3 暗盘/爆炒报道
    var hype = (ctx.hypeByCode[code] || []).slice(0, 4);
    hype.forEach(function (h) {
      var hot = /升|爆|炒高/.test(h.title);
      sigs.push({ level: hot ? 'mid' : 'low', type: 'hype', text: '暗盘/首日动态：' + h.title + '（' + h.date + '）', url: h.url, source: '华富财经《新股情報》' });
    });
    // 4 传闻/媒体点名（中性，附原文链接）
    var rumor = (ctx.rumorByCode[code] || []).slice(0, 3);
    rumor.forEach(function (r) {
      sigs.push({ level: 'mid', type: 'rumor', text: '媒体提及「' + r.kws.join('、') + '」：' + r.title + '（' + r.date + '）', url: r.url, source: '公开报道（仅供参考）' });
    });
    // 5 东财全网舆情（股吧散户帖 + 财经号自媒体）
    var buzz = (ctx.buzzByCode[rec.code] || []).slice(0, 4);
    buzz.forEach(function (b) {
      var lv = b.level || 'low';
      var lead = (b.kws && b.kws.length) ? ('网络提及「' + b.kws.join('、') + '」：')
                 : (b.type === 'guba' ? '股吧讨论：' : '财经号提及：');
      sigs.push({ level: lv, type: 'buzz',
        text: lead + b.title + '（' + b.date + '）',
        url: b.url, source: b.source });
    });
    // 去重
    var seen = {}, uniq = [];
    sigs.forEach(function (s) { var k = s.type + '|' + s.text; if (!seen[k]) { seen[k] = 1; uniq.push(s); } });
    // 信号级别计数
    var n = { high: 0, mid: 0, low: 0 };
    uniq.forEach(function (s) { n[s.level]++; });
    var flag = n.high >= 1 ? 'high' : (n.mid >= 2 ? 'mid' : (uniq.length ? 'low' : 'none'));
    return { flag: flag, items: uniq, count: uniq.length };
  }

  /* ------------------------------------------------------------- 主流程 */
  // deps.pdfText(url) => Promise<string>，由浏览器（pdf.js）或 Node 注入

  // ---- 华富财经《新股情報》「今起招股」稿：招股详情通用补全（与 Python 引擎同源）----
  var HF_RES = [
    ['offer_shares', /(?:發售股數|发售股数)[：:]\s*([\d,]+(?:\.\d+)?)\s*[萬万]股/],
    ['hk_shares',    /([\d]+(?:\.\d+)?)\s*[萬万]股\s*\(\s*([\d]+(?:\.\d+)?)\s*%\s*\)\s*(?:為|为)香港發售/],
    ['intl_shares',  /([\d]+(?:\.\d+)?)\s*[萬万]股\s*\(\s*([\d]+(?:\.\d+)?)\s*%\s*\)\s*(?:為|为)國際發售/],
    ['price_all',    /(?:發售價|发售价)[：:]\s*([\d]+(?:\.\d+)?)\s*元\s*(?:至\s*([\d]+(?:\.\d+)?)\s*元)?/],
    ['lot',          /每手(?:股數|股数)[：:]\s*([\d,]+)\s*股/],
    ['entry',        /入場費[：:]\s*([\d,]+(?:\.\d+)?)\s*元/],
    ['offer_range',  /公開發售日期[：:]\s*(\d{4})年(\d{1,2})月(\d{1,2})日\s*至\s*(\d{4})年(\d{1,2})月(\d{1,2})日/],
    ['pricing_raw',  /定價日期[：:]\s*(\d{4})年(\d{1,2})月(\d{1,2})日/],
    ['listing_raw',  /上市日期[：:]\s*(\d{4})年(\d{1,2})月(\d{1,2})日/],
    ['sponsor',      /保薦人[：:]\s*([^；;。]+?)\s*(?:；\s*安排行|。|$)/],
    ['gs',           /另有\s*([\d]+(?:\.\d+)?)\s*%\s*超額配股權/],
    ['funds_raw',    /集資規模[：:]\s*([\d]+(?:\.\d+)?)\s*億\s*元?\s*(?:至\s*([\d]+(?:\.\d+)?)\s*億\s*元)?/],
    ['cs_intro',     /基石投資者[：:]\s*[^，。]*?引入\s*(.+?)\s*為基石投資者/],
    ['cs_amt',       /基石投資者[：:][^。]*?投資金額(?:共約|約|共)?\s*([\d,]+(?:\.\d+)?)\s*(億元|万元|萬元)/]
  ];

  function _hfPdate(y, m, d) {
    return ('0000' + y).slice(-4) + '-' + ('0' + m).slice(-2) + '-' + ('0' + d).slice(-2);
  }

  function _hfParseOffer(text) {
    var d = {};
    HF_RES.forEach(function (pair) {
      var m = pair[1].exec(text);
      if (!m) return;
      var g = m;
      try {
        switch (pair[0]) {
          case 'offer_shares': d.offer_shares = Math.round(parseFloat(g[1].replace(/,/g, '')) * 10000); break;
          case 'hk_shares': d.hk_shares = Math.round(parseFloat(g[1]) * 10000); d.hk_pct = parseFloat(g[2]); break;
          case 'intl_shares': d.intl_shares = Math.round(parseFloat(g[1]) * 10000); break;
          case 'price_all': var lo = parseFloat(g[1]); var hi = g[2] ? parseFloat(g[2]) : lo; d.price_floor = lo; d.price_cap = hi; break;
          case 'lot': d.lot = parseInt(g[1].replace(/,/g, ''), 10); break;
          case 'entry': d.entry_fee = parseFloat(g[1].replace(/,/g, '')); break;
          case 'offer_range': d.start_date = _hfPdate(g[1], g[2], g[3]); d.close_date = _hfPdate(g[4], g[5], g[6]); break;
          case 'pricing_raw': d.pricing_date = _hfPdate(g[1], g[2], g[3]); break;
          case 'listing_raw': d.listing_date = _hfPdate(g[1], g[2], g[3]); break;
          case 'sponsor': d.sponsor = g[1].replace(/\s+/g, ''); break;
          case 'gs': d.greenshoe = true; break;
          case 'funds_raw': var fl = parseFloat(g[1]); var fh = g[2] ? parseFloat(g[2]) : fl; d.funds_mid_yi = (fl + fh) / 2; break;
          case 'cs_intro': d.cs_names = g[1].replace(/\s+/g, '').split(/[、及]/).filter(function (x) { return x; }); break;
          case 'cs_amt': var u = g[2] || '億元'; var v = parseFloat(g[1].replace(/,/g, '')); d.cs_amt_yi = (u === '億元') ? v : v / 10000; break;
        }
      } catch (e) {}
    });
    return d;
  }

  function applyHfFacts(rec, f) {
    if (!rec.offer) rec.offer = {};
    var o = rec.offer;
    if (f.sponsor) { o.sponsor = f.sponsor; rec.sponsor_src = 'hf'; }
    if (f.price_floor != null) o.price_floor = f.price_floor;
    if (f.price_cap != null) o.price_cap = f.price_cap;
    if (f.lot) o.lot = f.lot;
    if (f.offer_shares) o.offer_shares = f.offer_shares;
    if (f.hk_shares) o.hk_shares = f.hk_shares;
    if (f.intl_shares) o.intl_shares = f.intl_shares;
    if (f.hk_pct != null) o.hk_ratio = f.hk_pct;
    if (f.start_date) o.start_date = f.start_date;
    if (f.close_date) o.close_date = f.close_date;
    if (f.pricing_date) o.pricing_date = f.pricing_date;
    if (f.listing_date) o.listing_date = f.listing_date;
    if (f.greenshoe) o.greenshoe = true;
    if (f.entry_fee) o.entry_fee = f.entry_fee;
    if (f.cs_names && f.cs_names.length) {
      o.cornerstone = true; o.cornerstone_names = f.cs_names.slice();
      if (!o.star_cornerstones) o.star_cornerstones = [];
      if (f.cs_amt_yi && f.funds_mid_yi) o.cs_ratio_pct = Math.round(f.cs_amt_yi / f.funds_mid_yi * 1000) / 10;
    }
  }

  var HF_KWS = ['今起招股', '新股情報', '招股'];
  var HF_CACHE_KEY = 'hkIpoHfSnapshot';

  function _hfMergeInto(out, items) {
    var added = 0;
    (items || []).forEach(function (a) {
      var title = a.title || '';
      if (title.indexOf('招股') < 0) return;
      var txt = E._hfText(a.body || '');
      var codes = (title.match(/[（(](\d{5})[）)]/g) || []).map(function (x) { return x.replace(/[^0-9]/g, ''); });
      if (!codes.length) codes = (txt.match(/[（(](\d{5})[）)]/g) || []).map(function (x) { return x.replace(/[^0-9]/g, ''); });
      if (!codes.length) return;
      var f = _hfParseOffer(txt);
      if (!(f.sponsor || f.price_cap)) return;
      codes.forEach(function (c) {
        if (!out[c] || Object.keys(f).length > Object.keys(out[c]).length) { out[c] = f; added++; }
      });
    });
    return added;
  }

  function _hfCacheSave(out) {
    try {
      if (typeof localStorage !== 'undefined')
        localStorage.setItem(HF_CACHE_KEY, JSON.stringify({ t: new Date().toISOString(), items: out }));
    } catch (e) {}
  }

  function _hfCacheLoad() {
    try {
      if (typeof localStorage === 'undefined') return {};
      var s = localStorage.getItem(HF_CACHE_KEY);
      if (!s) return {};
      var c = JSON.parse(s);
      return (c && c.items) || {};
    } catch (e) { return {}; }
  }

  async function fetchHfOffers(onLog) {
    var out = {};
    var reached = false;
    for (var k = 0; k < HF_KWS.length; k++) {
      var d = null;
      for (var i = 0; i < 3; i++) {
        try { d = await quamSearch(HF_KWS[k], 60); break; }
        catch (e) { if (i === 2) d = null; else await sleep(1500 * (i + 1)); }
      }
      if (!d) { if (onLog) onLog('华富检索词「' + HF_KWS[k] + '」抓取失败'); continue; }
      reached = true;
      var n = _hfMergeInto(out, d.items);
      if (onLog) onLog('华富检索词「' + HF_KWS[k] + '」命中 ' + n + ' 只（累计 ' + Object.keys(out).length + ' 只）');
      if (k === 0 && Object.keys(out).length >= 10) break;
    }
    if (!reached) {
      var c = _hfCacheLoad();
      if (Object.keys(c).length && onLog) onLog('华富接口不可用，改用本地缓存快照 ' + Object.keys(c).length + ' 只');
      return c;
    }
    if (Object.keys(out).length) _hfCacheSave(out);
    return out;
  }

  async function build(opts) {
    opts = opts || {};
    var days = opts.days || 45;
    var onLog = opts.onLog || function () {};
    var pdfText = opts.pdfText;
    var concDays = opts.concDays || 720;

    onLog('正在读取港交所公告（近 ' + days + ' 天）…');
    var anns = await fetchAnnouncements(days);
    onLog('取到公告 ' + anns.length + ' 条，筛选新上市文件…');

    var grouped = {};
    anns.forEach(function (a) {
      var k = E.classify(a.title);
      if (k !== 'offer' && k !== 'result') return;
      var g = grouped[a.code] || (grouped[a.code] = { code: a.code, name: a.name });
      var ats = function (x) { var m = /^(\d{2})\/(\d{2})\/(\d{4})\s+(\d{2}):(\d{2})$/.exec(x.date || ''); return m ? Date.UTC(+m[3], +m[2] - 1, +m[1], +m[4], +m[5]) : -8.64e15; };
      if (!g[k] || ats(a) > ats(g[k])) { g[k] = a; g.name = a.name || g.name; }
    });

    // 招股公告通常早于配发结果公告，可能落在 days 窗口之外：对缺 offer 的标的延长窗口补抓一次
    var missingOffer = Object.keys(grouped).filter(function (c) { return !grouped[c].offer; });
    if (missingOffer.length) {
      try {
        var wideAll = await fetchAnnouncements(days + 45);
        var wats = function (x) { var m = /^(\d{2})\/(\d{2})\/(\d{4})\s+(\d{2}):(\d{2})$/.exec((x && x.date) || ''); return m ? Date.UTC(+m[3], +m[2] - 1, +m[1], +m[4], +m[5]) : -8.64e15; };
        wideAll.forEach(function (a) {
          if (missingOffer.indexOf(a.code) < 0 || E.classify(a.title) !== 'offer') return;
          var g = grouped[a.code];
          if (!g.offer || wats(a) > wats(g.offer)) { g.offer = a; g.name = a.name || g.name; }
        });
      } catch (e) { onLog('延长窗口补抓招股公告失败：' + (e.message || e)); }
    }

    var codes = Object.keys(grouped);
    onLog('识别到 ' + codes.length + ' 只新股，开始解析招股/配发 PDF（共 ' +
      codes.reduce(function (n, c) { return n + (grouped[c].offer ? 1 : 0) + (grouped[c].result ? 1 : 0); }, 0) + ' 份）…');

    // 限制并发，避免 pdf.js / 网络过载
    var recs = [];
    var queue = codes.slice();
    var workers = Math.min(opts.concurrency || 4, queue.length);
    var done = 0;
    async function worker() {
      while (queue.length) {
        var code = queue.shift();
        var g = grouped[code];
        var rec = { code: code, name: g.name };
        var kinds = ['offer', 'result'];
        for (var ki = 0; ki < kinds.length; ki++) {
          var kind = kinds[ki], a = g[kind];
          if (!a || !pdfText) continue;
          try {
            var txt = await pdfText(a.link);
            rec[kind] = kind === 'offer' ? E.parseOffer(txt) : E.parseResult(txt);
            rec[kind + '_date'] = a.date;
            rec[kind + '_link'] = a.link;
          } catch (e) { rec[kind + '_error'] = String(e.message || e); }
        }
        done++; onLog('PDF 解析进度 ' + done + '/' + codes.length + '：' + rec.name + ' ' + code);
        recs.push(rec);
      }
    }
    await Promise.all(Array.from({ length: workers }, worker));

    // 保荐人补全：招股书封面多为 logo，正文正则常识别不到；用内置历史库（同标的）补齐
    var spMap = opts.sponsorByCode || {};
    recs.forEach(function (rec) {
      if (!rec.offer || rec.offer.sponsor) return;
      var c = ('00000' + String(rec.code || '').replace(/\D/g, '')).slice(-5);
      var sp = spMap[rec.code] || spMap[c];
      if (sp) { rec.offer.sponsor = sp; rec.sponsor_src = 'hist'; }
    });

    // 华富财经《新股情報》「今起招股」稿：招股详情规整（保荐人/招股价/每手/基石/日期），
    // 招股书封面保荐人为 logo、PDF 正则常抓不到，故在此作通用补全（随后锚点表会再覆盖已核实项）
    try {
      var _hfOff = await fetchHfOffers(onLog);
      if (onLog) onLog('华富「今起招股」稿 ' + Object.keys(_hfOff).length + ' 只');
      recs.forEach(function (rec) {
        var hc = ('00000' + String(rec.code || '').replace(/\D/g, '')).slice(-5);
        var hf = _hfOff[hc] || _hfOff[rec.code];
        if (hf) applyHfFacts(rec, hf);
      });
    } catch (e) { if (onLog) onLog('华富今起招股稿失败：' + (e && e.message || e)); }

    // 权威锚点表：封面保荐人 / 基石专章 / 绿鞋 / 机制 / 国际配售倍数等 PDF 正文正则提取不到、
    // 但已据招股书·配发结果公告及公开报道核实的事实，在评分前强制回填，保证云端重跑不丢。
    recs.forEach(function (rec) {
      var c = ('00000' + String(rec.code || '').replace(/\D/g, '')).slice(-5);
      var f = MANUAL_FACTS[rec.code] || MANUAL_FACTS[c];
      if (!f) return;
      if (!rec.offer) rec.offer = {};
      var o = rec.offer;
      if (f.sponsor) { o.sponsor = f.sponsor; rec.sponsor_src = 'anchor'; }
      if (f.cs && f.cs.length) {
        o.cornerstone = true; o.cornerstone_names = f.cs.slice();
        if (f.csRatio != null) o.cs_ratio_pct = f.csRatio;
        o.star_cornerstones = (f.stars || []).slice();
      } else {
        o.cornerstone = false; o.cornerstone_names = []; o.star_cornerstones = [];
      }
      if (typeof f.gs === 'boolean') o.greenshoe = f.gs;
      if ('stab' in f) o.stabilizing = f.stab;
      if (typeof f.mechB === 'boolean') o.mechanism_b = f.mechB;
      if (f.hkMax != null) o.hk_ratio_max = f.hkMax;
      if (f.listingDate) o.listing_date = f.listingDate;
      if (f.sector) o.sector = f.sector;
      if (f.intl != null) { if (!rec.result) rec.result = {}; rec.result.intl_oversub = f.intl; }
      // 写回展示字段：招股书封面/专章表格正则常抓不到，缺失会让页面显示退化成单一价、并少计筹码分
      if (f.lot != null) o.lot = f.lot;
      if (f.priceFloor != null) o.price_floor = f.priceFloor;
      else if (o.price_floor == null && rec.result && rec.result.range_floor != null) o.price_floor = rec.result.range_floor;
      if (f.priceCap != null) o.price_cap = f.priceCap;
      else if (o.price_cap == null && rec.result && rec.result.range_cap != null) o.price_cap = rec.result.range_cap;
      if (f.offerShares != null) o.offer_shares = f.offerShares;
      if (f.hkShares != null) o.hk_shares = f.hkShares;
      if (f.startDate) o.start_date = f.startDate;
      if (f.closeDate) o.close_date = f.closeDate;
      if (f.hkRatio != null) o.hk_ratio = f.hkRatio;
      else if (o.hk_ratio == null && o.hk_shares && o.offer_shares) o.hk_ratio = Math.round(o.hk_shares / o.offer_shares * 1000) / 10;
    });

    // 孖展
    var margins = {};
    try { onLog('读取华富财经逐家券商孖展…'); margins = await fetchMarginHf(onLog); onLog('孖展覆盖 ' + Object.keys(margins).length + ' 只'); }
    catch (e) { onLog('孖展读取失败（不影响其余评分）：' + (e.message || e)); }

    // 做盘信号上下文
    var ctx = { concByCode: {}, sponsorConcentration: {}, hypeByCode: {}, rumorByCode: {}, buzzByCode: {}, discByCode: {} };
    try {
      onLog('读取港交所「股权高度集中」官方警示（近 ' + concDays + ' 天）…');
      var conc = await fetchConcentrationNotices(concDays, 400);
      conc.forEach(function (c) { (ctx.concByCode[c.code] = ctx.concByCode[c.code] || []).push(c); });
      onLog('官方警示 ' + conc.length + ' 条，覆盖 ' + Object.keys(ctx.concByCode).length + ' 只；并抓取暗盘/爆炒与公开提及…');
      var hypeP = fetchHypeArticles(onLog).then(function (h) { ctx.hypeByCode = h; }).catch(function (e) { onLog('暗盘稿失败：' + e.message); });
      var rumP = fetchRumorMentions(onLog).then(function (r) { ctx.rumorByCode = r; }).catch(function (e) { onLog('公开提及抓取失败：' + e.message); });
      var buzzP = fetchEastmoneyBuzz(recs, onLog).then(function (b) { ctx.buzzByCode = b; }).catch(function (e) { onLog('东财舆情抓取失败：' + e.message); });
      await Promise.all([hypeP, rumP, buzzP]);
      // 公开讨论 Top5（依赖 hypeByCode / buzzByCode 已就绪，单独兜底）
      try { ctx.discByCode = await fetchDiscussions(recs, ctx, onLog); }
      catch (e) { onLog('公开讨论 Top5 抓取失败（不影响其余）：' + (e.message || e)); ctx.discByCode = {}; }

      // 保荐人历史警示：用历史库 h（若页面已带）关联“保荐人 -> 被警示项目”
      if (opts.sponsorHistory) {
        var sh = opts.sponsorHistory; // {保荐人名: [公司名…]}
        ctx.sponsorConcentration = sh;
      } else {
        // 无历史库时，用本批 rec 的保荐人 + conc 公司名做不到关联（conc 是已上市公司、当前批无其保荐人）
        ctx.sponsorConcentration = {};
      }
    } catch (e) {
      onLog('做盘信号部分失败（不影响评分）：' + (e.message || e));
    }

    // 同期在招数量（用招股区间判断）
    function activeAt(rec, d) {
      var o = rec.offer || {};
      var s = o.start_date ? Date.parse(o.start_date) : null;
      var en = o.close_date ? Date.parse(o.close_date) : null;
      if (s == null || en == null) return null;
      return d >= s && d <= en;
    }
    var ref = Date.now();
    recs.forEach(function (rec) {
      var o = rec.offer || {};
      if (margins[rec.code]) rec.margin = margins[rec.code];
      var _fp0 = (rec.result && rec.result.final_price != null) ? rec.result.final_price : o.price_cap;
      if (o.offer_shares && _fp0) rec.funds_hkd = o.offer_shares * _fp0;
      var n = recs.filter(function (x) { return activeAt(x, (o.close_date ? Date.parse(o.close_date) : ref)) === true; }).length;
      rec.concurrent = Math.max(n || 1, 1);
    });

    // 评分 + 信号
    recs.forEach(function (rec) {
      var pair = E.scoreStock(rec, rec.concurrent || 1);
      rec.scores = pair[0]; rec.basis = pair[1]; rec.total = pair[2];
      var cr = E.crowdOf(rec, rec.total);
      rec.entry = cr[0]; rec.crowd_pen = cr[1]; rec.crowd_tags = cr[2];
      var lt = E.lightOf(rec.total, rec.entry, rec.crowd_pen);
      rec.light = lt[0]; rec.light_desc = lt[1];
      var vd = E.verdictOf(rec.total);
      rec.verdict = vd[0]; rec.advice = vd[1];
      rec.status = statusOf(rec);
      try { rec.signals = buildSignals(rec, ctx); } catch (e) { rec.signals = { flag: 'none', items: [], count: 0 }; }
      try { rec.discussions = (ctx.discByCode[String(rec.code||'').padStart(5,'0')] || []).slice(0, 5); } catch (e) { rec.discussions = []; }
      try { rec.playbook = playbookTips(rec); } catch (e) { rec.playbook = []; }
    });

    recs.sort(function (a, b) {
      return (a.status === '招股中' ? 0 : 1) - (b.status === '招股中' ? 0 : 1) || b.total - a.total;
    });

    var now = new Date();
    return {
      generated_at: now.getFullYear() + '-' + pad(now.getMonth() + 1) + '-' + pad(now.getDate()) + ' ' +
        pad(now.getHours()) + ':' + pad(now.getMinutes()),
      engine: 'web',
      source: '港交所披露易（浏览器实时解析 PDF）＋ 华富财经《新股情報》孖展/暗盘 ＋ 港交所股权集中警示',
      dims: E.DIMS.map(function (d) { return { key: d[0], name: d[1], weight: d[2] }; }),
      stocks: recs
    };
  }

  function statusOf(rec) {
    var o = rec.offer || {};
    var now = new Date(); now.setHours(0,0,0,0);
    function pd(s){ if(!s) return null; const t=Date.parse(s+'T00:00:00'); return isNaN(t)?null:new Date(t); }
    var cd = pd(o.close_date), ld = pd(o.listing_date);
    if (POSTPONED[String(rec.code||'').padStart(5,'0')]) return '延迟上市';
    if (ld && ld.getTime() <= now.getTime()) return '已上市';
    if (rec.result && rec.result.final_price != null) return '已定价';
    if (cd && cd.getTime() < now.getTime()) return '已截止';
    if (cd) return '招股中';
    return '待定';
  }

  /* ------------------------------------------------------- 新股暗盘日程 */
  // 阿斯达克「新股暗盘」页为服务端直出，可跨域读取；辉立/富途实时报价仅暗盘时段由前端渲染，取不到。
  // 已走完暗盘的标的，该页只显示「供应商不支援」、不留收盘，故分系统收盘价用下方已核实锚点回填。
  // ===== 权威锚点表（保荐人/基石/绿鞋/机制/国际配售倍数，已据公告与公开报道核实）=====
  var MANUAL_FACTS = {
    "02437": {
      "sponsor": "中國國際金融香港證券有限公司（中金，獨家）",
      "cs": [
        "青州國有投資集團",
        "ACCF Capital",
        "泰康人壽"
      ],
      "csRatio": 35.77,
      "stars": [
        "泰康人壽"
      ],
      "gs": true,
      "stab": "中國國際金融香港證券有限公司",
      "mechB": true,
      "hkMax": null
    },
    "07682": {
      "sponsor": "華富建業企業融資有限公司（獨家）",
      "cs": [
        "New Heritage Healthcare（陶氏家族）",
        "Activation Fund（胡野碧）"
      ],
      "csRatio": 36.57,
      "stars": [],
      "gs": true,
      "stab": "華富建業證券有限公司",
      "mechB": true,
      "lot": 1000,
      "priceFloor": 1.29,
      "hkMax": null,
      "listingDate": "2026-12-16",
      "sector": "医疗保健 · 中成药"
    },
    "06800": {
      "sponsor": "招商證券（香港）有限公司、國泰君安融資有限公司（聯席）",
      "cs": [
        "SinoFortune Fund SPC",
        "前海國際基金管理",
        "CDH Global Frontier（鼎暉）",
        "高騰國際資產管理"
      ],
      "csRatio": 36.9,
      "stars": [],
      "gs": false,
      "stab": null,
      "mechB": true,
      "lot": 50,
      "priceFloor": 216,
      "hkMax": null
    },
    "00977": {
      "sponsor": "華泰金融控股（香港）有限公司（獨家）",
      "cs": [],
      "csRatio": null,
      "stars": [],
      "gs": false,
      "stab": null,
      "mechB": true,
      "hkMax": 15,
      "intl": 2.08
    },
    "09941": {
      "sponsor": "廣發證券、中國國際金融香港證券有限公司、中信證券（聯席）",
      "cs": [],
      "csRatio": null,
      "stars": [],
      "gs": true,
      "stab": "中國國際金融香港證券有限公司",
      "mechB": true,
      "lot": 50,
      "intl": 3.01
    },
    "02384": {
      "sponsor": "UBS AG Hong Kong Branch、海通國際證券、廣發證券、中信證券（聯席）",
      "cs": [
        "禮來",
        "比亞迪",
        "梅賽德斯-奔馳",
        "諾和諾德",
        "Bosch"
      ],
      "csRatio": 50,
      "stars": [
        "禮來",
        "比亞迪",
        "奔馳",
        "諾和諾德"
      ],
      "gs": true,
      "stab": "UBS AG Hong Kong Branch",
      "mechB": true,
      "lot": 100,
      "intl": 3.17
    },
    "03275": {
      "sponsor": "華英證券（香港）有限公司（獨家）",
      "cs": [
        "先聲藥業",
        "蘇州市資產管理"
      ],
      "csRatio": 4.6,
      "stars": [],
      "gs": true,
      "stab": "華英證券（香港）有限公司",
      "mechB": true,
      "intl": 1.32
    },
    "02206": {
      "sponsor": "廣發證券、農銀國際（聯席）",
      "cs": [],
      "csRatio": null,
      "stars": [],
      "gs": false,
      "stab": null,
      "mechB": true,
      "intl": 1.25
    },
    "03707": {
      "sponsor": "國泰君安融資有限公司（獨家）",
      "cs": [],
      "csRatio": null,
      "stars": [],
      "gs": false,
      "stab": null,
      "mechB": true,
      "intl": 1.41
    },
    "06935": {
      "sponsor": "中信證券（香港）（獨家）",
      "cs": [],
      "csRatio": null,
      "stars": [],
      "gs": false,
      "stab": null,
      "mechB": true,
      "hkMax": null,
      "intl": 1.79
    },
    "09621": {
      "sponsor": "中信建投（國際）融資有限公司（獨家）",
      "cs": [
        "CDH Global（鼎暉投資）"
      ],
      "csRatio": 5.6,
      "stars": [],
      "gs": false,
      "stab": null,
      "mechB": true,
      "intl": 1.3
    },
    "02681": {
      "sponsor": "中信建投國際（獨家）",
      "cs": [
        "Flourish Holding",
        "Pine Vigor Capital",
        "傳音國際",
        "江波龍",
        "Gottfried",
        "雄獅有限公司",
        "陳俊成"
      ],
      "csRatio": 42.5,
      "stars": [],
      "gs": true,
      "stab": "中信建投國際",
      "mechB": true,
      "priceFloor": 72.29,
      "intl": 1.45
    },
    "03364": {
      "sponsor": "華泰國際、廣發證券（聯席）",
      "cs": [
        "啟承資本",
        "順德國資"
      ],
      "csRatio": 16.7,
      "stars": [],
      "gs": false,
      "stab": null,
      "mechB": true,
      "intl": 1.48
    },
    "02065": {
      "sponsor": "國泰君安國際（獨家）",
      "cs": [],
      "csRatio": null,
      "stars": [],
      "gs": false,
      "stab": "國泰君安國際",
      "mechB": false,
      "hkRatio": 5,
      "intl": 1.05
    },
    "07672": {
      "sponsor": "中信建投國際（獨家）",
      "cs": [],
      "csRatio": null,
      "stars": [],
      "gs": false,
      "stab": "中信建投國際",
      "mechB": true,
      "intl": 1.13
    },
    "09917": {
      "sponsor": "華泰國際、中信證券、中信里昂（聯席）",
      "cs": [
        "歌爾微電子",
        "瑞聲科技",
        "舜宇光學",
        "國調基金",
        "招商銀行"
      ],
      "csRatio": 45.68,
      "stars": [
        "國調基金",
        "招商銀行"
      ],
      "gs": true,
      "stab": null,
      "mechB": false,
      "priceFloor": 231,
      "hkRatio": 5,
      "hkMax": null
    },
    "00054": {
      "sponsor": "廣發證券（獨家）",
      "cs": [
        "廣發基金",
        "匯添富基金",
        "富國基金",
        "易方達基金"
      ],
      "csRatio": 26.3,
      "stars": [
        "易方達基金"
      ],
      "gs": true,
      "stab": null,
      "mechB": true
    },
    "03671": {
      "sponsor": "中國國際金融香港證券有限公司（獨家）",
      "cs": [
        "建精東投（合肥國資）"
      ],
      "csRatio": 19.61,
      "stars": [],
      "gs": true,
      "stab": "中國國際金融香港證券有限公司",
      "mechB": false,
      "hkMax": null,
      "lot": 200,
      "priceFloor": 16.20,
      "priceCap": 16.20,
      "startDate": "2026-12-21",
      "closeDate": "2026-12-24",
      "listingDate": "2026-12-30",
      "sector": "工業機器人 · 具身智能"
    },
    "03917": {
      "sponsor": "中信建投（國際）融資有限公司、平安證券（香港）資本有限公司（聯席）",
      "cs": [],
      "csRatio": null,
      "stars": [],
      "gs": false,
      "stab": null,
      "mechB": true,
      "hkMax": null,
      "lot": 500,
      "priceFloor": 9.03,
      "priceCap": 9.03,
      "offerShares": 44684000,
      "startDate": "2026-12-18",
      "closeDate": "2026-12-23",
      "listingDate": "2026-12-29",
      "sector": "新能源·储能"
    },
    "06155": {
      "sponsor": "農銀國際融資有限公司（獨家）",
      "cs": [],
      "csRatio": null,
      "stars": [],
      "gs": false,
      "stab": null,
      "mechB": false,
      "hkMax": null,
      "lot": 100,
      "priceFloor": 38.88,
      "priceCap": 38.88,
      "offerShares": 11602500,
      "hkShares": 580200,
      "startDate": "2026-12-21",
      "closeDate": "2026-12-24",
      "listingDate": "2026-12-30",
      "sector": "半導體 · 端側 AI 芯片"
    },
    "03257": {
      "sponsor": "中國國際金融香港證券有限公司、浦銀國際融資有限公司（聯席）",
      "cs": [
        "香港道氏技術（A股 300409 全資子公司）"
      ],
      "csRatio": 16.67,
      "stars": [],
      "gs": true,
      "stab": "中國國際金融香港證券有限公司",
      "mechB": true,
      "hkMax": null,
      "lot": 100,
      "priceFloor": 26.31,
      "priceCap": 36.83,
      "offerShares": 11403500,
      "startDate": "2026-12-21",
      "closeDate": "2026-12-24",
      "listingDate": "2026-12-30",
      "sector": "智能測控裝備"
    }
  };

  var GREY_URL = 'https://www.aastocks.com/sc/stocks/market/ipo/greymarket.aspx';
  var HK_HOLIDAYS_2026 = {
    '2026-01-01':1,'2026-02-17':1,'2026-02-18':1,'2026-02-19':1,'2026-04-03':1,
    '2026-04-04':1,'2026-04-06':1,'2026-04-07':1,'2026-05-01':1,'2026-05-25':1,
    '2026-06-19':1,'2026-07-01':1,'2026-09-26':1,'2026-10-19':1,'2026-12-25':1
  };
  // 已核实锚点：仅在公开报道明确区分辉立/富途系统时才填收盘价；未披露保持 null，绝不拿利弗莫尔/耀才冒充。
  var GREY_MANUAL = {
    '00977': { final_price:131.20, oversub:'≈4520倍', lottery:'约1%', phillip:null, futu:null,
      grey_note:'认购倍数与一手中签率为市场初步/复盘口径，最终以配发结果公告为准；12/07 暗盘。' },
    '03364': { final_price:24.48, oversub:'22.56倍', lottery:'', phillip:'24.60', phillip_chg:0.49, futu:'24.50', futu_chg:0.08,
      grey_note:'辉立收 24.60（+0.49%）、富途收 24.50（+0.08%），分系统收盘价据观点网 12/04 报道。' },
    '03707': { final_price:6.25, oversub:'2869.46倍', lottery:'1.00%', industry:'电子功能材料', phillip:null, futu:null,
      grey_note:'辉立/富途分系统收盘价未公开披露：16:24 盘中辉立约 6.11(-2.24%)、富途约 6.25(平开)；市场通用暗盘口径收 6.06(-3.00%)（另有利弗莫尔系统收 5.90(-5.60%)），均非辉立/富途分系统收盘价，不并入两列。一手中签率 1.00%（85,207 份申请，机制B无回拨）。' },
    '03275': { final_price:12.07, oversub:'2543.07倍', lottery:'', phillip:'23.50', phillip_chg:94.7, futu:'23.22', futu_chg:92.38,
      grey_note:'上一场暗盘参考：辉立收 23.50（+94.7%）、富途收 23.22（+92.38%）；首日(12/04)高开90%后回落，收涨12.26%。' },
    '09941': { final_price:52.00, oversub:'5228.77倍', lottery:'', phillip:'49.32', phillip_chg:-5.15, futu:'51.35', futu_chg:-1.25,
      grey_note:'辉立收 49.32（-5.15%）、富途收 51.35（-1.25%）；次日 11/24 上市首日破发。' },
    '02384': { final_price:86.80, oversub:'0.52倍', lottery:'', phillip:'82.00', phillip_chg:-5.53, futu:'80.35', futu_chg:-7.43,
      grey_note:'辉立收 82.00（-5.53%）、富途收 80.35（-7.43%）；分系统收盘据阿斯达克 10/27 报道。' },
    '02206': { final_price:40.20, oversub:'2190.99倍', lottery:'', phillip:'49.54', phillip_chg:23.23, futu:'50.55', futu_chg:25.75,
      grey_note:'辉立收 49.54（+23.2%）、富途收 50.55（+25.7%）；分系统收盘据阿斯达克 11/10 报道。' },
    '06935': { final_price:24.90, oversub:'3.43倍', lottery:'', phillip:'27.00', phillip_chg:8.43, futu:'26.00', futu_chg:4.42,
      grey_note:'辉立收 27.00（+8.43%）、富途收 26.00（+4.42%）；华富财经/阿斯达克 11/12 报道。' },
    '09621': { final_price:9.78, oversub:'1388.75倍', lottery:'', phillip:'21.66', phillip_chg:121.47, futu:'21.52', futu_chg:120.04,
      grey_note:'辉立收 21.66（+121.47%）、富途收 21.52（+120.04%）；分系统收盘据公开报道。' },
    '02681': { final_price:72.83, oversub:'2.37倍', lottery:'100%', industry:'半导体 · 存储器', phillip:'72.25', phillip_chg:-0.80, futu:null,
      grey_note:'辉立收 72.25（-0.80%）；富途分系统收盘价公开渠道未单独披露（盘中一度高开 5.7% 报 77 元后回落），保持「未披露」，不以其他系统口径代替。一手中签率 100%（4,625 份申请，机制B无回拨）。' },
    '02065': { final_price:9.90, oversub:'13.95倍', lottery:'', phillip:'13.10', phillip_chg:32.32, futu:'12.95', futu_chg:30.81,
      grey_note:'辉立收 13.10（+32.32%）、富途收 12.95（+30.8%）；分系统收盘据公开报道。' },
    '07672': { final_price:8.88, oversub:'9.84倍', lottery:'', phillip:'10.06', phillip_chg:13.29, futu:'10.15', futu_chg:14.30,
      grey_note:'辉立收 10.06（+13.3%）、富途收 10.15（+14.3%）；分系统收盘据阿斯达克 11/09 报道。' },
    '09917': { final_price:231.00, oversub:'2.11倍', lottery:'', phillip:'221.20', phillip_chg:-4.24, futu:'221.00', futu_chg:-4.33,
      grey_note:'富途收 221.00（-4.33%）；辉立盘中平开 231、每手 25 股账面蚀 245 港元，据此推算收盘约 221.20。' },
    '06800': { final_price:218.00, oversub:'713.91倍', lottery:'0.29%', phillip:'275.20', phillip_chg:26.24, futu:'274.00', futu_chg:25.69,
      grey_note:'辉立收 275.20（+26.2%）、富途收 274.00（+25.7%）；分系统收盘据阿斯达克 12/17 报道。一手中签率 0.29%（约 4.6 万人申购，认购 1200 手方稳获 1 手）。' },
    '07682': { final_price:1.32, oversub:'3008.28倍', lottery:'1.00%', phillip:'1.24', phillip_chg:-6.06, futu:'1.26', futu_chg:-4.55,
      grey_note:'辉立收 1.24（-6.06%）、富途收 1.26（-4.55%）；分系统收盘据阿斯达克 12/15 报道。一手中签率 1.00%（78,473 人申购，机制B无回拨，认购 4000 手稳中 1 手）。' },
    '02437': { final_price:11.00, oversub:'293.80倍', lottery:'', phillip:'10.82', phillip_chg:-1.64, futu:'10.82', futu_chg:-1.64,
      grey_note:'辉立、富途两套暗盘均收 10.82（-1.64%）；分系统收盘据观点网/经济通 12/14 报道。' }
  };
  // 延迟/终止上市：招股结束后因市况暂缓、未挂牌（无暗盘、不计入打分与当期清单）。
  var POSTPONED = { '00054': 1 };
  var GREY_SYSTEMS = [
    { id: 'phillip', name: '辉立暗盘', venue: '辉立交易场（Phillip Mart）',
      share: '全市场约 80% 暗盘成交量', tone: '风向标',
      note: '机构参与较多，业内默认参考基准；大盘股辉立往往偏高。',
      watch: 'https://www.phillip.com.hk/',
      brokers: ['辉立证券','华泰国际','老虎证券','华盛通','长桥','复星恒利','尊嘉证券','友信证券','玖富证券','东方证券国际','广发香港','国信香港','海通国际','哈富证券','东财国际'] },
    { id: 'futu', name: '富途暗盘', venue: '富途自研暗盘',
      share: '散户最常用', tone: '散户盘',
      note: '用户基数大，小盘股炒作活跃、暗盘价常偏高。',
      watch: 'https://www.futunn.com/hk/ipo',
      brokers: ['富途牛牛','盈立证券','致富证券','盈宝证券'] }
  ];
  function _greyClean(t) { return (t || '').replace(/<[^>]+>/g, '').replace(/&nbsp;/g, ' ').trim(); }
  function _greyDate(v) {
    v = (v || '').replace(/\//g, '-').trim();
    return /^\d{4}-\d{2}-\d{2}$/.test(v) ? v : '';
  }
  function _greyISODate(d){ return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-'+String(d.getDate()).padStart(2,'0'); }
  function _greyParse(s){ if(!s) return null; const t=Date.parse((s||'').replace(/\//g,'-')+'T00:00:00'); return isNaN(t)?null:new Date(t); }
  function prevTradingDay(d){
    const x=new Date(d.getTime()); x.setHours(0,0,0,0);
    do { x.setDate(x.getDate()-1); } while (x.getDay()===0||x.getDay()===6||HK_HOLIDAYS_2026[_greyISODate(x)]);
    return x;
  }
  function enrichGrey(data, fetched){
    const byCode={}; (fetched&&fetched.items||[]).forEach(function(it){ byCode[String(it.symbol).padStart(5,'0')]=it; });
    const today=new Date(); today.setHours(0,0,0,0);
    const items=[];
    (data.stocks||[]).forEach(function(s){
      const code=String(s.code).padStart(5,'0');
      if (POSTPONED[code]) return;  // 延迟/终止上市的标的无暗盘记录
      const o=s.offer||{}, r=s.result||{};
      let ld=_greyParse(o.listing_date);
      if(!ld){ const ext=byCode[code]; if(ext&&ext.listing_date) ld=_greyParse(ext.listing_date); }
      if(!ld) return;
      const gd=prevTradingDay(ld);
      if(gd < new Date(today.getTime()-120*864e5)) return;
      const ext=byCode[code]||{}, man=GREY_MANUAL[code]||{};
      let oversub='';
      if(r.hk_oversub!=null){ oversub=(+r.hk_oversub).toFixed(2).replace(/0+$/,'').replace(/\.$/,'')+'倍'; }
      else oversub=man.oversub||'';
      const gstatus = gd<today?'已收暗盘':(gd.getTime()===today.getTime()?'今日暗盘':'待暗盘');
      items.push({
        symbol:code, code:code+'.HK', name:s.name||ext.name||'', industry:o.sector||ext.industry||man.industry||'',
        final_price:(r.final_price!=null?r.final_price:man.final_price)||null,
        oversub:oversub, lottery:man.lottery||'', steady:man.steady||'',
        grey_date:_greyISODate(gd), listing_date:_greyISODate(ld), grey_status:gstatus,
        phillip:man.phillip!=null?man.phillip:null, phillip_chg:man.phillip_chg,
        futu:man.futu!=null?man.futu:null, futu_chg:man.futu_chg, grey_note:man.grey_note||''
      });
    });
    items.sort(function(a,b){ return a.grey_date<b.grey_date?1:-1; });
    const d=new Date(), p2=function(n){ return (n<10?'0':'')+n; };
    return {
      generated_at:d.getFullYear()+'-'+p2(d.getMonth()+1)+'-'+p2(d.getDate())+' '+p2(d.getHours())+':'+p2(d.getMinutes()),
      source:'阿斯达克财经网 · 新股暗盘 ＋ 港交所配发结果 ＋ 公开暗盘报道（分系统）', source_url:GREY_URL,
      session:'暗盘交易时段 16:15–18:30（半日市 14:15–16:30）',
      systems:GREY_SYSTEMS, items:items
    };
  }
  async function fetchGrey(data) {
    var html = '', extItems = [];
    try { html = await (await fetch(GREY_URL, { cache: 'no-store' })).text(); } catch (e) { html = ''; }
    var re = /<tr>([\s\S]*?)<\/tr>/g, m;
    while ((m = re.exec(html))) {
      var row = m[1];
      var tds = row.match(/<td[^>]*>[\s\S]*?<\/td>/g) || [];
      if (tds.length < 8) continue;
      var sym = /company-summary\?symbol=(\d{5})[^"]*">([^<]+)<\/a>/.exec(row);
      if (!sym) continue;
      var cells = tds.map(function (t) { return _greyClean(t.replace(/^<td[^>]*>/, '').replace(/<\/td>$/, '')); });
      extItems.push({
        symbol: sym[1], code: sym[1] + '.HK', name: sym[2], industry: cells[1],
        grey_date: _greyDate(cells[6]), listing_date: _greyDate(cells[7])
      });
    }
    return enrichGrey(data || { stocks: [] }, { items: extItems });
  }

  return {
    build: build,
    fetchGrey: fetchGrey,
    fetchAnnouncements: fetchAnnouncements,
    fetchConcentrationNotices: fetchConcentrationNotices,
    fetchMarginHf: fetchMarginHf,
    fetchHypeArticles: fetchHypeArticles,
    fetchRumorMentions: fetchRumorMentions,
    fetchEastmoneyBuzz: fetchEastmoneyBuzz,
    buildSignals: buildSignals,
    quamSearch: quamSearch,
    searchUrl: searchUrl,
    statusOf: statusOf
  };
});'''



# ------------------------------------------------- 新股暗盘（辉立 / 富途 · 二套）
GREY_URL = "https://www.aastocks.com/sc/stocks/market/ipo/greymarket.aspx"

# 香港新股暗盘在「上市前一交易日 16:15–18:30（半日市 14:15–16:30）」由券商内部撮合。
# 市场基本由「辉立系」与「富途系」两大系统分治：两套各自独立撮合、互不联通，报价常有价差。
# 接入券商名单据公开资料整理，仅作参考，请以券商实际支持为准。
GREY_SYSTEMS = [
    {"id": "phillip", "name": "辉立暗盘", "venue": "辉立交易场（Phillip Mart）",
     "share": "全市场约 80% 暗盘成交量", "tone": "风向标",
     "note": "机构参与较多，业内默认参考基准；大盘股辉立往往偏高。",
     "watch": "https://www.phillip.com.hk/",
     "brokers": ["辉立证券", "华泰国际", "老虎证券", "华盛通", "长桥", "复星恒利",
                 "尊嘉证券", "友信证券", "玖富证券", "东方证券国际", "广发香港",
                 "国信香港", "海通国际", "哈富证券", "东财国际"]},
    {"id": "futu", "name": "富途暗盘", "venue": "富途自研暗盘",
     "share": "散户最常用", "tone": "散户盘",
     "note": "用户基数大，小盘股炒作活跃、暗盘价常偏高。",
     "watch": "https://www.futunn.com/hk/ipo",
     "brokers": ["富途牛牛", "盈立证券", "致富证券", "盈宝证券"]},
]


# 已核实的当期暗盘锚点（定价 / 公开超购 / 一手中签率 / 辉立·富途分系统收盘价）。
# 阿斯达克「新股暗盘」页对已走完暗盘的标的只显示「供应商不支援」、不留收盘报价，
# 且超额倍数/中签率列长期为 N/A，故这些经多源核实的数值在此固化回填；
# 辉立/富途分系统收盘价只在公开报道明确区分系统时才填写，未披露则保持 None，绝不拿其他系统（如利弗莫尔、耀才）冒充。
GREY_MANUAL = {
    "00977": {  # 酷芯：上限定价 131.20、公开超购 4515.73 倍、机制B不回拨、一手中签率 1%；12/07 暗盘两套均翻倍
        "final_price": 131.20, "oversub": "4515.73倍", "lottery": "1%",
        "phillip": "263.20", "phillip_chg": 100.61, "futu": "264.40", "futu_chg": 101.52,
        "grey_note": "富途暗盘收 264.40（+101.52%，富途资讯/格隆汇口径）；辉立暗盘第三方分系统复盘口径收 263.20"
                     "（+100.61%，高开190、最高268、振幅约59%），该价与媒体广泛标注的利弗莫尔暗盘收盘价相同"
                     "（两套系统当日同价），引用请注意口径。盘中（约16:20）综合暗盘报价约271（+106.6%）、"
                     "盘中区间190–276。机制B不回拨、无基石、无稳价人/绿鞋，华泰国际独家保荐，国际配售2.08倍。",
    },
    "03364": {  # 袁记食品：定价 24.48、公开超购 22.56 倍；12/04 暗盘微涨（观点网分系统收盘）
        "final_price": 24.48, "oversub": "22.56倍", "lottery": "",
        "phillip": "24.60", "phillip_chg": 0.49, "futu": "24.50", "futu_chg": 0.08,
        "grey_note": "辉立收 24.60（+0.49%）、富途收 24.50（+0.08%），分系统收盘价据观点网 12/04 报道。",
    },
    "03707": {  # 贝斯特材：定价 6.25、公开超购 2869.46 倍、一手中签率 1%；12/04 暗盘破发，辉立/富途分系统收盘未公开披露
        "final_price": 6.25, "oversub": "2869.46倍", "lottery": "1.00%", "industry": "电子功能材料",
        "phillip": None, "futu": None,
        "grey_note": "辉立/富途分系统收盘价未公开披露：16:24 盘中辉立约 6.11(-2.24%)、富途约 6.25(平开)；"
                     "市场通用暗盘口径收 6.06(-3.00%)（另有利弗莫尔系统收 5.90(-5.60%)），均非辉立/富途分系统收盘价，不并入两列。"
                     "一手中签率 1.00%（85,207 份申请，机制B无回拨）。",
    },
    "03275": {  # 微亿智造：定价 12.07（下限）、公开超购 2543.07 倍；12/03 暗盘两套均近翻倍（观点网/新浪分系统收盘）
        "final_price": 12.07, "oversub": "2543.07倍", "lottery": "",
        "phillip": "23.50", "phillip_chg": 94.7, "futu": "23.22", "futu_chg": 92.38,
        "grey_note": "上一场暗盘参考：辉立收 23.50（+94.7%）、富途收 23.22（+92.38%）；首日(12/04)高开90%后回落，收涨12.26%。",
    },
    "09941": {  # 先通醫藥－Ｂ：定价 52.00；11/23 暗盘转弱，次日首挂破发
        "final_price": 52.00,
        "phillip": "49.32", "phillip_chg": -5.15, "futu": "51.35", "futu_chg": -1.25,
        "grey_note": "辉立收 49.32（-5.15%）、富途收 51.35（-1.25%）；次日 11/24 上市首日破发。",
    },
    "02384": {  # 東山精密：定价 86.80；10/27 暗盘破发
        "final_price": 86.80,
        "phillip": "82.00", "phillip_chg": -5.53, "futu": "80.35", "futu_chg": -7.43,
        "grey_note": "辉立收 82.00（-5.53%）、富途收 80.35（-7.43%）；分系统收盘据阿斯达克 10/27 报道。",
    },
    "02206": {  # 新荷花：定价 40.20；11/10 暗盘大涨
        "final_price": 40.20,
        "phillip": "49.54", "phillip_chg": 23.23, "futu": "50.55", "futu_chg": 25.75,
        "grey_note": "辉立收 49.54（+23.2%）、富途收 50.55（+25.7%）；分系统收盘据阿斯达克 11/10 报道。",
    },
    "06935": {  # 國星宇航：定价 24.90；11/12 暗盘微涨
        "final_price": 24.90,
        "phillip": "27.00", "phillip_chg": 8.43, "futu": "26.00", "futu_chg": 4.42,
        "grey_note": "辉立收 27.00（+8.43%）、富途收 26.00（+4.42%）；华富财经/阿斯达克 11/12 报道。",
    },
    "09621": {  # 遠信儲能：定价 9.78；11/06 暗盘翻倍
        "final_price": 9.78,
        "phillip": "21.66", "phillip_chg": 121.47, "futu": "21.52", "futu_chg": 120.04,
        "grey_note": "辉立收 21.66（+121.47%）、富途收 21.52（+120.04%）；分系统收盘据公开报道。",
    },
    "02681": {  # 宏芯宇：定价 72.83、公开超购 2.37 倍、一手中签率 100%；11/11 暗盘破发，富途分系统收盘未披露
        "final_price": 72.83, "oversub": "2.37倍", "lottery": "100%", "industry": "半导体 · 存储器",
        "phillip": "72.25", "phillip_chg": -0.80, "futu": None,
        "grey_note": "辉立收 72.25（-0.80%）；富途分系统收盘价公开渠道未单独披露（盘中一度高开 5.7% 报 77 元后回落），"
                     "保持「未披露」，不以其他系统口径代替。一手中签率 100%（4,625 份申请，机制B无回拨）。",
    },
    "02065": {  # 一微科技：定价 9.90；11/11 暗盘大涨
        "final_price": 9.90,
        "phillip": "13.10", "phillip_chg": 32.32, "futu": "12.95", "futu_chg": 30.81,
        "grey_note": "辉立收 13.10（+32.32%）、富途收 12.95（+30.8%）；分系统收盘据公开报道。",
    },
    "07672": {  # 芯德半導體：定价 8.88；11/09 暗盘上涨
        "final_price": 8.88,
        "phillip": "10.06", "phillip_chg": 13.29, "futu": "10.15", "futu_chg": 14.30,
        "grey_note": "辉立收 10.06（+13.3%）、富途收 10.15（+14.3%）；分系统收盘据阿斯达克 11/09 报道。",
    },
    "09917": {  # 登臨科技－Ｐ：定价 231.00；11/09 暗盘破发
        "final_price": 231.00,
        "phillip": "221.20", "phillip_chg": -4.24, "futu": "221.00", "futu_chg": -4.33,
        "grey_note": "富途收 221.00（-4.33%）；辉立盘中平开 231、每手 25 股账面蚀 245 港元，据此推算收盘约 221.20。",
    },
    "06800": {  # 晶存科技：定价 218.00（近下限）；12/17 暗盘两套均大涨
        "final_price": 218.00, "oversub": "713.91倍", "lottery": "0.29%",
        "phillip": "275.20", "phillip_chg": 26.24, "futu": "274.00", "futu_chg": 25.69,
        "grey_note": "辉立收 275.20（+26.2%）、富途收 274.00（+25.7%）；分系统收盘据阿斯达克 12/17 报道。一手中签率 0.29%（约 4.6 万人申购，认购 1200 手方稳获 1 手）。",
    },
    "07682": {  # 保濟元和ＴＣＭ：定价 1.32（区间中位数偏下）；12/15 暗盘破发
        "final_price": 1.32, "oversub": "3008.28倍", "lottery": "1.00%",
        "phillip": "1.24", "phillip_chg": -6.06, "futu": "1.26", "futu_chg": -4.55,
        "grey_note": "辉立收 1.24（-6.06%）、富途收 1.26（-4.55%）；分系统收盘据阿斯达克 12/15 报道。一手中签率 1.00%（78,473 人申购，机制B无回拨，认购 4000 手稳中 1 手）。",
    },
    "02437": {  # 坦博爾：定价 11.00（上限）；12/14 暗盘小幅破发
        "final_price": 11.00, "oversub": "293.80倍", "lottery": "",
        "phillip": "10.82", "phillip_chg": -1.64, "futu": "10.82", "futu_chg": -1.64,
        "grey_note": "辉立、富途两套暗盘均收 10.82（-1.64%）；分系统收盘据观点网/经济通 12/14 报道。",
    },
}

# 延迟/终止上市：招股结束后因市况暂缓、未挂牌（无暗盘、不计入打分与当期清单）。
POSTPONED_MANUAL = {
    "00054": "和美藥業－Ｂ：2026-11-04 公告鉴于现行市况延迟全球发售及上市，11-09 起退款，未挂牌。",
}


# 2026 年港股公众假期（仅需覆盖暗盘日推算；遇周末/假期向前回退到最近交易日）。
HK_HOLIDAYS_2026 = {
    "2026-01-01", "2026-02-17", "2026-02-18", "2026-02-19", "2026-04-03",
    "2026-04-04", "2026-04-06", "2026-04-07", "2026-05-01", "2026-05-25",
    "2026-06-19", "2026-07-01", "2026-09-26", "2026-10-19", "2026-12-25",
}


def prev_trading_day(d):
    """返回日期 d 的上一个港股交易日（跳过周末与已知公众假期）。"""
    d = d - datetime.timedelta(days=1)
    while d.weekday() >= 5 or d.strftime("%Y-%m-%d") in HK_HOLIDAYS_2026:
        d = d - datetime.timedelta(days=1)
    return d


def enrich_grey(data, fetched, recent_days=120):
    """以主数据（offer/result）为基准生成暗盘日程，阿斯达克只补充名称/行业。

    - 暗盘日 = 上市日前一交易日，统一自动推算，不依赖来源页是否填写；
    - 定价 / 公开超购优先取主数据 result，再用 GREY_MANUAL 已核实值补充；
    - 辉立/富途分系统收盘价只采用 GREY_MANUAL 中明确区分系统的数值；
    - 只保留未来暗盘与最近 recent_days 天内已走完暗盘的标的。
    """
    by_code = {}
    for it in (fetched or {}).get("items", []):
        c = str(it.get("symbol") or "").zfill(5)
        if c:
            by_code[c] = it
    today = _bj_today()
    items = []
    for s in data.get("stocks", []):
        code = str(s.get("code") or "").zfill(5)
        if code in POSTPONED_MANUAL:
            continue  # 延迟上市/终止的标的没有暗盘记录，不进入暗盘表
        o = s.get("offer", {}) or {}
        r = s.get("result", {}) or {}
        ld = _parse_date(o.get("listing_date") or "")
        if not ld:
            ext = by_code.get(code) or {}
            lds = ext.get("listing_date") or ""
            ld = _parse_date(lds) if lds else None
        if not ld:
            continue
        gd = prev_trading_day(ld)
        if gd < today - datetime.timedelta(days=recent_days):
            continue  # 暗盘已过去太久，不再占据当期暗盘表
        ext = by_code.get(code) or {}
        man = GREY_MANUAL.get(code, {})
        final_price = r.get("final_price") or man.get("final_price")
        hk_over = r.get("hk_oversub")
        oversub = ("%s倍" % ("%.2f" % hk_over).rstrip("0").rstrip(".")) if hk_over else man.get("oversub", "")
        lottery = man.get("lottery", "")
        status = "已收暗盘" if gd < today else ("今日暗盘" if gd == today else "待暗盘")
        items.append({
            "symbol": code, "code": code + ".HK",
            "name": s.get("name") or ext.get("name", ""),
            "industry": o.get("sector") or ext.get("industry", "") or man.get("industry", ""),
            "final_price": final_price,
            "oversub": oversub, "lottery": lottery, "steady": man.get("steady", ""),
            "grey_date": gd.strftime("%Y-%m-%d"), "listing_date": ld.strftime("%Y-%m-%d"),
            "grey_status": status,
            "phillip": man.get("phillip"), "phillip_chg": man.get("phillip_chg"),
            "futu": man.get("futu"), "futu_chg": man.get("futu_chg"),
            "grey_note": man.get("grey_note", ""),
        })
    items.sort(key=lambda x: x["grey_date"], reverse=True)
    return {
        "generated_at": _bj_now(),
        "source": "阿斯达克财经网 · 新股暗盘 ＋ 港交所配发结果 ＋ 公开暗盘报道（分系统）",
        "source_url": GREY_URL,
        "session": "暗盘交易时段 16:15–18:30（半日市 14:15–16:30）",
        "systems": GREY_SYSTEMS,
        "items": items,
    }


def fetch_grey(data=None):
    """抓取阿斯达克「新股暗盘」页取得名称/行业，再用主数据 enrich 出完整暗盘日程。

    阿斯达克页为服务端直出；其辉立/富途实时报价仅暗盘时段由前端渲染，静态页取不到，
    且对已走完暗盘的标的不留收盘，故真实分系统收盘价由 enrich_grey 的已核实锚点回填。
    """
    fetched = {"items": []}

    def _norm(v):
        v = (v or "").strip()
        return "" if v in ("N/A", "n/a", "-", "－", "不支援", "供應商不支援",
                           "供应商不支援", "不支持") else v

    def _d(v):
        v = (v or "").replace("/", "-").strip()
        return v if re.match(r"^\d{4}-\d{2}-\d{2}$", v) else ""

    try:
        raw = _get(GREY_URL, timeout=20).decode("utf-8", "ignore")
        ext_items = []
        for r in re.findall(r"<tr>(.*?)</tr>", raw, re.S):
            tds = re.findall(r"<td[^>]*>(.*?)</td>", r, re.S)
            if len(tds) < 8:
                continue
            m = re.search(r'company-summary\?symbol=(\d{5})[^"]*">([^<]+)</a>', r)
            if not m:
                continue
            cells = [re.sub(r"<[^>]+>", "", t).replace("&nbsp;", " ").strip() for t in tds]
            ext_items.append({
                "symbol": m.group(1), "code": m.group(1) + ".HK", "name": m.group(2),
                "industry": cells[1], "grey_date": _d(cells[6]),
                "listing_date": _d(cells[7]),
            })
        fetched = {"items": ext_items}
    except Exception:
        fetched = {"items": []}  # 网络失败时仅用主数据推算，不阻塞

    return enrich_grey(data or {}, fetched)


def build_html(data, hist=None, grey=None):
    return (_TPL
            .replace("__CSS__", _CSS)
            .replace("/*__ENGINE_CORE__*/", _CORE)
            .replace("/*__ENGINE_RUNNER__*/", _RUNNER)
            .replace("__JS__", _JS)
            .replace("/*__DATA__*/", json.dumps(data, ensure_ascii=False))
            .replace("/*__HIST__*/", json.dumps(hist or {}, ensure_ascii=False))
            .replace("/*__GREY__*/", json.dumps(grey or {}, ensure_ascii=False))
            .replace("__TITLE__", "港股打新自动评分台 · %s" % data["generated_at"][:10]))


def merge_prev_history(out_dir, prev):
    """把旧历史库中更完整的字段回填进刚重建的历史库。

    历史库里的「保荐人」等信息部分来自本机缓存（招股章程抽取结果），
    在全新环境（如云端定时任务）里没有该缓存，重建后这些字段会大面积变空。
    此处用旧库补全：保荐人与层级以旧库为准（本地已逐只校验），其余字段仅在新库缺失时回填。
    在 build_history 之后调用，确保随后生成的页面内嵌的是合并后的历史库。
    """
    hp = os.path.join(out_dir, "hk_ipo_history.json")
    try:
        new = json.load(open(hp, encoding="utf-8"))
    except Exception:
        return
    old_items = {}
    for x in (prev or {}).get("items", []):
        c = str(x.get("code") or "").zfill(5)
        if c:
            old_items[c] = x
    FILL = ["sp", "tier", "issue", "pmin", "pmax", "rng", "lot", "entry", "shares", "funds",
            "fo", "fc", "hi", "lo", "sub", "win", "mktcap", "listing", "name",
            "gs", "cs", "mb", "old", "stab", "latest", "diff"]
    AUTH = ("sp", "tier")

    def _empty(v):
        return v is None or v == "" or (isinstance(v, (list, dict)) and not v)

    items = new.get("items", [])
    codes = set()
    filled = 0
    for it in items:
        c = str(it.get("code") or "").zfill(5)
        codes.add(c)
        o = old_items.get(c)
        if not o:
            continue
        for k in AUTH:
            if not _empty(o.get(k)) and it.get(k) != o.get(k):
                it[k] = o.get(k)
                filled += 1
        for k in FILL:
            if k in AUTH:
                continue
            if _empty(it.get(k)) and not _empty(o.get(k)):
                it[k] = o.get(k)
                filled += 1
    w = new.get("window") or {}
    lo = w.get("from") or ""
    readd = 0
    for c, o in old_items.items():
        if c in codes:
            continue
        lst = str(o.get("listing") or "")
        if lo and lst and lst < lo:
            continue
        items.append(o)
        readd += 1
    items.sort(key=lambda x: str(x.get("listing") or ""), reverse=True)
    valid = [x for x in items if x.get("fc") is not None and x.get("issue")]

    def _stat(rows):
        n = len(rows)
        if not n:
            return {"n": 0}
        fc = sorted(x["fc"] for x in rows)
        med = fc[n // 2] if n % 2 else round((fc[n // 2 - 1] + fc[n // 2]) / 2, 2)
        opens = [x["fo"] for x in rows if x.get("fo") is not None]
        return {"n": n, "up": len([v for v in fc if v > 0]), "down": len([v for v in fc if v < 0]),
                "flat": len([v for v in fc if v == 0]),
                "break_rate": round(len([v for v in fc if v < 0]) / n * 100, 1),
                "avg": round(sum(fc) / n, 2), "med": med,
                "avg_open": round(sum(opens) / len(opens), 2) if opens else None,
                "best": {"code": max(rows, key=lambda x: x["fc"])["code"],
                         "name": max(rows, key=lambda x: x["fc"])["name"],
                         "fc": max(x["fc"] for x in rows)},
                "worst": {"code": min(rows, key=lambda x: x["fc"])["code"],
                          "name": min(rows, key=lambda x: x["fc"])["name"],
                          "fc": min(x["fc"] for x in rows)}}

    by_month = {}
    for x in valid:
        if x.get("listing"):
            by_month.setdefault(x["listing"][:7], []).append(x)
    new["generated_at"] = _bj_now()
    new["window"] = {"from": (valid[-1]["listing"] if valid else None),
                     "to": (valid[0]["listing"] if valid else None),
                     "months": w.get("months", 14), "n": len(items), "n_valid": len(valid)}
    new["market"] = _stat(valid)
    new["by_month"] = [dict(_stat(v), ym=k) for k, v in sorted(by_month.items())]
    new["items"] = items
    tiers = {}
    for x in items:
        t = x.get("tier") or "未识别"
        tiers[t] = tiers.get(t, 0) + 1
    meta = new.get("sponsor_meta") or {}
    meta.setdefault("definition", "一线/二线/中小 三档（见页面「方法论・保荐人层级」）")
    meta.update({"covered": sum(1 for x in items if x.get("tier")),
                 "total": len(items), "tiers": tiers})
    new["sponsor_meta"] = meta
    json.dump(new, open(hp, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("[merge] 补全字段 %d 处，补回条目 %d 只；样本 %d，有效 %d，保荐人覆盖 %d/%d"
          % (filled, readd, len(items), len(valid), meta["covered"], meta["total"]))


def increment_history_from_data(data):
    """每日增量：把在售数据包里已上市、已公布配发结果但历史库尚未收录的标的补进去（轻量、不抓K线）。
    首日涨跌(fo/fc/hi/lo)留空，不计入胜率统计(valid 要求 fc 非空)，周日全量重建时再补行情并覆盖。"""
    hp = os.path.join(os.path.dirname(os.path.abspath(__file__)), "hk_ipo_history.json")
    if not os.path.exists(hp):
        return 0
    try:
        hist = json.load(open(hp, encoding="utf-8"))
    except Exception:
        return 0
    have = {str(x.get("code")).zfill(5) for x in hist.get("items", [])}
    added = 0
    for s in data.get("stocks", []):
        c = str(s.get("code", "")).zfill(5)
        o = s.get("offer") or {}
        r = s.get("result") or {}
        if c in have:
            continue
        if s.get("status") not in ("已上市", "延迟上市"):
            continue
        if not r.get("final_price"):
            continue
        issue = _ff(r.get("final_price")) or _ff(o.get("price_cap"))
        pmin = _ff(o.get("price_floor"))
        pmax = _ff(o.get("price_cap"))
        lot = o.get("lot")
        shares = _ff(o.get("offer_shares"))
        rng = round((pmax - pmin) / pmin * 100, 2) if (pmin and pmax and pmax > pmin) else None
        sp = (o.get("sponsor") or "").strip()
        item = {
            "code": c,
            "name": s.get("name") or o.get("company") or "",
            "listing": (o.get("listing_date") or None),
            "issue": round(issue, 3) if issue else None,
            "pmin": pmin, "pmax": pmax, "rng": rng,
            "lot": lot,
            "entry": round(lot * issue * 1.01008, 0) if (lot and issue) else None,
            "shares": shares,
            "funds": (s.get("funds_hkd") or (round(issue * shares, 0) if (issue and shares) else None)),
            "gs": bool(o.get("greenshoe")), "cs": bool(o.get("cornerstone")),
            "mb": bool(o.get("mechanism_b")), "old": bool(o.get("has_oldshares")),
            "stab": bool(o.get("stabilizing")),
            "sp": sp, "tier": (eng.sponsor_tier(sp) if sp else ""),
            "fo": None, "fc": None, "hi": None, "lo": None,
            "latest": None, "diff": None,
            "sub": (_ff(r.get("hk_oversub")) if r else None),
            "win": None,
            "mktcap": (round(_ff(r.get("total_shares")) * issue, 0)
                       if (_ff(r.get("total_shares")) and issue) else None),
            "_inc": True,
        }
        hist.setdefault("items", []).append(item)
        have.add(c)
        added += 1
    if added:
        hist["items"].sort(key=lambda x: (x.get("listing") or ""), reverse=True)
        hist["generated_at"] = _bj_now()
        w = hist.get("window") or {}
        w["n"] = len(hist["items"])
        hist["window"] = w
        json.dump(hist, open(hp, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    return added


def main(days=45, hist_months=0):
    out_dir = os.path.dirname(os.path.abspath(__file__))
    data = build(days=days)
    with open(os.path.join(out_dir, "hk_ipo_data.json"), "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    hp = os.path.join(out_dir, "hk_ipo_history.json")
    prev_hist = None
    if hist_months and os.path.exists(hp):
        try:
            prev_hist = json.load(open(hp, encoding="utf-8"))
        except Exception:
            prev_hist = None
    if hist_months:
        try:
            build_history(int(hist_months))
        except Exception as e:
            print("历史库更新失败：%r（沿用已有历史库）" % e)
    if prev_hist:
        try:
            merge_prev_history(out_dir, prev_hist)
        except Exception as e:
            print("历史库合并失败：%r（保留重建结果）" % e)
    # 每日增量回填：把已配发但历史库未收录的新上市股补进样本（首日行情留待周日全量补）
    try:
        _added = increment_history_from_data(data)
        if _added:
            print("历史库增量回填 %d 只（首日行情待周日全量补）" % _added)
    except Exception as e:
        print("历史库增量回填失败：%r（沿用已有历史库）" % e)
    hist = {}
    if os.path.exists(hp):
        with open(hp, encoding="utf-8") as f:
            hist = json.load(f)
    gp = os.path.join(out_dir, "hk_ipo_grey.json")
    grey = None
    try:
        grey = fetch_grey(data)
        with open(gp, "w", encoding="utf-8") as f:
            json.dump(grey, f, ensure_ascii=False, indent=1)
        print("暗盘日程 %d 只（主数据推算 ＋ 阿斯达克/公开报道核实）" % len(grey.get("items", [])))
    except Exception as e:
        print("暗盘日程抓取失败：%r（用主数据推算兜底）" % e)
        try:
            grey = enrich_grey(data, {"items": []})
            with open(gp, "w", encoding="utf-8") as f:
                json.dump(grey, f, ensure_ascii=False, indent=1)
        except Exception:
            if os.path.exists(gp):
                try:
                    grey = json.load(open(gp, encoding="utf-8"))
                except Exception:
                    grey = None
    html = build_html(data, hist, grey)
    path = os.path.join(out_dir, "港股打新自动评分台.html")
    with open(path, "w", encoding="utf-8") as f:
        f.write(html)
    print("已生成 %s" % path)
    print("样本 %d 只，其中招股中 %d 只；历史库 %d 只" % (
        len(data["stocks"]), len([s for s in data["stocks"] if s["status"] == "招股中"]),
        len(hist.get("items", []))))
    for s in data["stocks"][:10]:
        print("  %s %-10s %-5s 评分 %.1f  %s" % (s["code"], s["name"], s["status"], s["total"], s["verdict"]))


if __name__ == "__main__":
    _d = int(sys.argv[1]) if len(sys.argv) > 1 else 45
    _h = int(sys.argv[2]) if len(sys.argv) > 2 else 0
    main(_d, _h)
