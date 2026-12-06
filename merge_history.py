# -*- coding: utf-8 -*-
"""
合并历史库：以本次重建结果（新库）为主线，用仓库里已有的历史库（旧库）补齐缺失字段。

为什么需要它：
    历史库里的「保荐人」等信息，部分来自本机缓存（招股章程抽取结果）。
    在 GitHub Actions 这类全新环境里没有该缓存，重建后这些字段会大面积变空。
    本脚本把旧库中更完整的字段回填进新库，并补回本次偶发抓取失败的条目，
    使云端重建后的历史库与本地保持一致，且只增不减。

用法：
    python3 merge_history.py <新库路径> [旧库路径]
就地更新「新库路径」。
"""
import datetime
import json
import sys
from collections import Counter

NEWP = sys.argv[1] if len(sys.argv) > 1 else "hk_ipo_history.json"
OLDP = sys.argv[2] if len(sys.argv) > 2 else ""

# 缺失时用旧库补齐的字段
FILL = ["sp", "tier", "issue", "pmin", "pmax", "rng", "lot", "entry", "shares", "funds",
        "fo", "fc", "hi", "lo", "sub", "win", "mktcap", "listing", "name",
        "gs", "cs", "mb", "old", "stab", "latest", "diff"]

# 以旧库为准的字段：保荐人与层级在本地已逐只校验，云端抓取口径可能不同，故直接采用旧值
AUTHORITATIVE = ["sp", "tier"]


def empty(v):
    """空值判定：None / 空字符串 / 空容器 视为缺失（0 与 False 视为有效值）。"""
    return v is None or v == "" or (isinstance(v, (list, dict)) and not v)


def main():
    new = json.load(open(NEWP, encoding="utf-8"))
    old_items = {}
    if OLDP:
        try:
            o = json.load(open(OLDP, encoding="utf-8"))
            old_items = {str(x.get("code")).zfill(5): x for x in o.get("items", [])}
        except Exception as e:
            print("[merge] 读取旧库失败：%r（按全新库处理）" % e)

    items = new.get("items", [])
    codes = set()
    filled = 0
    for it in items:
        c = str(it.get("code")).zfill(5)
        codes.add(c)
        o = old_items.get(c)
        if not o:
            continue
        for k in AUTHORITATIVE:
            if not empty(o.get(k)) and it.get(k) != o.get(k):
                it[k] = o.get(k)
                filled += 1
        for k in FILL:
            if k in AUTHORITATIVE:
                continue
            if empty(it.get(k)) and not empty(o.get(k)):
                it[k] = o.get(k)
                filled += 1

    # 补回旧库中仍在窗口内、但本次未抓到的条目（抓取偶发失败）
    w = new.get("window") or {}
    lo = w.get("from") or ""
    readd = 0
    for c, o in old_items.items():
        if c in codes:
            continue
        lst = str(o.get("listing") or "")
        if lo and lst and lst < lo:
            continue          # 超出窗口，丢弃
        items.append(o)
        readd += 1

    items.sort(key=lambda x: str(x.get("listing") or ""), reverse=True)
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

    new["generated_at"] = datetime.datetime.now().strftime("%Y-%m-%d %H:%M")
    new["window"] = {"from": (valid[-1]["listing"] if valid else None),
                     "to": (valid[0]["listing"] if valid else None),
                     "months": w.get("months", 14), "n": len(items), "n_valid": len(valid)}
    new["market"] = stat(valid)
    new["by_month"] = [{"ym": k, **stat(v)} for k, v in sorted(by_month.items())]
    new["items"] = items

    tiers = Counter((x.get("tier") or "未识别") for x in items)
    meta = new.get("sponsor_meta") or {}
    meta.setdefault("definition", "一线/二线/中小 三档（见页面「方法论・保荐人层级」）")
    meta.update({"covered": sum(1 for x in items if x.get("tier")),
                 "total": len(items),
                 "tiers": dict(tiers)})
    new["sponsor_meta"] = meta

    json.dump(new, open(NEWP, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("[merge] 补全字段 %d 处，补回条目 %d 只" % (filled, readd))
    print("[merge] 样本 %d，有效首日 %d，破发率 %.1f%%，首日均 %.2f%%"
          % (len(items), len(valid), new["market"].get("break_rate", 0), new["market"].get("avg", 0)))
    print("[merge] 保荐人覆盖 %d/%d，层级 %s" % (meta["covered"], meta["total"], meta["tiers"]))


if __name__ == "__main__":
    main()
