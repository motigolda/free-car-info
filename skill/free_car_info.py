#!/usr/bin/env python3
"""Plate lookup against data.gov.il (CKAN) - a faithful port of
https://motigolda.github.io/free-car-info/ . Stdlib only.

usage: python3 free_car_info.py PLATE [--json] [--refresh]
exit codes: 0 ok (found or not), 1 bad input, 2 network blocked, 3 API error
"""
import json, os, re, ssl, sys, time, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

API = "https://data.gov.il/api/3/action"
DISCOVERY_QUERY = "כלי רכב"
CONCURRENCY = 6
CACHE = os.path.expanduser("~/.cache/free-car-info/resources.json")
CACHE_TTL = 24 * 3600

LABELS = {
  "mispar_rechev":"מספר רישוי","tozeret_nm":"יצרן","tozeret_cd":"קוד יצרן",
  "tozeret_eretz_nm":"ארץ ייצור","kinuy_mishari":"כינוי מסחרי","degem_nm":"דגם",
  "degem_cd":"קוד דגם","sug_degem":"סוג דגם","ramat_gimur":"רמת גימור",
  "shnat_yitzur":"שנת ייצור","moed_aliya_lakvish":"עלייה לכביש","baalut":"סוג בעלות",
  "tzeva_rechev":"צבע","tzeva_cd":"קוד צבע","misgeret":"מספר שלדה",
  "degem_manoa":"דגם מנוע","sug_delek_nm":"סוג דלק","nefach_manoa":"נפח מנוע",
  "horsepower":"הספק","mivchan_acharon_dt":"מבחן רישוי אחרון","tokef_dt":"תוקף רישיון",
  "kilometer_test_aharon":"קילומטראז' בטסט האחרון",
  "ramat_eivzur_betihuty":"רמת אבזור בטיחותי","kvutzat_zihum":"קבוצת זיהום",
  "zmig_kidmi":"צמיג קדמי","zmig_ahori":"צמיג אחורי","sug_rechev_nm":"סוג רכב",
  "horaat_rishum":"הוראת רישום","bitul_dt":"תאריך ביטול רישום","sug_tag_kod":"קוד תג",
  "shnat_hamara":"שנת המרה","rank":"דירוג","mispar_manoa":"מספר מנוע",
  "rishum_rishon_dt":"רישום ראשון","baalut_dt":"תאריך בעלות","mkoriut_nm":"מקוריות",
}
CHANGE_FLAGS = [("shinui_mivne_ind","שינוי מבנה"),("gapam_ind","הסבה לגז (גפ\"ם)"),
                ("shnui_zeva_ind","שינוי צבע"),("shinui_zmig_ind","שינוי צמיג")]

class NetErr(Exception): pass
class ApiErr(Exception): pass

def label(k):
    if k in LABELS: return LABELS[k]
    if re.search(r"[֐-׿]", k): return k
    s = re.sub(r"\b(cd|dt|nm)\b", "", k.replace("_", " "))
    return re.sub(r"\s+", " ", s).strip() or k

def s(v): return "" if v is None else str(v).strip()
def digits(v): return re.sub(r"\D", "", s(v))
def is_private(v): return s(v) == "פרטי"

_ctx = ssl.create_default_context(
    cafile=os.environ.get("SSL_CERT_FILE") or os.environ.get("REQUESTS_CA_BUNDLE") or None)

def ckan(action, params):
    url = f"{API}/{action}?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"Accept": "application/json",
                                               "User-Agent": "free-car-info-skill"})
    try:
        with urllib.request.urlopen(req, timeout=30, context=_ctx) as r:
            data = json.load(r)
    except urllib.error.HTTPError as e:
        # 403 from a corporate/sandbox proxy surfaces as a tunnel error, not HTTPError
        raise ApiErr(f"HTTP {e.code}: {url}")
    except (urllib.error.URLError, OSError) as e:
        raise NetErr(f"{e}: {url}")
    if not data.get("success"): raise ApiErr(f"ckan success=false: {url}")
    return data["result"]

def discover(refresh=False):
    if not refresh and os.path.exists(CACHE) and time.time() - os.path.getmtime(CACHE) < CACHE_TTL:
        with open(CACHE, encoding="utf-8") as f: return json.load(f)
    res = ckan("package_search", {"q": DISCOVERY_QUERY, "rows": 100})
    found, seen = [], set()
    for pkg in res.get("results") or []:
        for r in pkg.get("resources") or []:
            if not r.get("datastore_active") or r["id"] in seen: continue
            seen.add(r["id"]); found.append({"id": r["id"], "dataset": pkg.get("title") or pkg.get("name")})
    os.makedirs(os.path.dirname(CACHE), exist_ok=True)
    with open(CACHE, "w", encoding="utf-8") as f: json.dump(found, f, ensure_ascii=False)
    return found

def is_real_match(rec, plate):
    # exact match on the plate field only - never on chassis/model codes etc.
    return any(re.fullmatch(r"mispar[_ ]rechev", k.strip(), re.I) and digits(v) == plate
               for k, v in rec.items())

def pick(recs, *keys):
    for k in keys:
        for r in recs:
            if s(r.get(k)): return s(r.get(k))
    return None

def parse_ym(v):
    m = re.fullmatch(r"(\d{4})(\d{2})", s(v))
    if not m or not 1 <= int(m[2]) <= 12: return None
    return int(m[1]) * 12 + int(m[2]) - 1, f"{m[2]}/{m[1]}"

def ownership(rows):
    hands = []
    for r in rows:
        dt, t = parse_ym(r.get("baalut_dt")), s(r.get("baalut"))
        if dt and t: hands.append({"ts": dt[0], "from": dt[1], "type": t})
    if not hands: return None
    hands.sort(key=lambda h: h["ts"])   # stable, like JS sort
    n = 0
    for i, h in enumerate(hands):
        h["is_dealer"] = h["type"] == "סוחר"   # dealer = intermediary, not a hand
        if not h["is_dealer"]: n += 1; h["hand"] = n
        last = i == len(hands) - 1
        nxt = None if last else hands[i + 1]["from"]
        h["period"] = f"מ-{h['from']}" if last else (h["from"] if nxt == h["from"] else f"{h['from']} – {nxt}")
        h["current"] = last
        del h["ts"]
    flagged = sorted({h["type"] for h in hands if not h["is_dealer"] and not is_private(h["type"])})
    return {"hands_count": n, "dealer_periods": len(hands) - n, "timeline": hands,
            "non_private_in_history": flagged}

def originality(rows):
    r = rows[0]
    m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", s(r.get("rishum_rishon_dt")))
    return {"first_registration": f"{m[3]}/{m[2]}/{m[1]}" if m else None,
            "engine_number": s(r.get("mispar_manoa")) or None,
            "km_last_test": s(r.get("kilometer_test_aharon")) or None,
            "reported_changes": [t for k, t in CHANGE_FLAGS if s(r.get(k)) == "1"],
            "originality_note": s(r.get("mkoriut_nm")) or None}

def lookup(plate, refresh=False):
    resources = discover(refresh)
    def one(r):
        try: res = ckan("datastore_search", {"resource_id": r["id"], "q": plate, "limit": 50})
        except ApiErr: return "failed"
        return [x for x in res.get("records") or [] if is_real_match(x, plate)]
    with ThreadPoolExecutor(CONCURRENCY) as ex:
        hits = list(ex.map(one, resources))      # NetErr propagates
    failed = sum(h == "failed" for h in hits)
    general, own_rows, orig_rows, datasets, gen_names = [], [], [], {}, []
    for r, exact in zip(resources, hits):
        if not exact or exact == "failed": continue
        datasets.setdefault(r["dataset"], []).extend(exact)
        if "baalut_dt" in exact[0]: own_rows += exact; continue
        if "shinui_mivne_ind" in exact[0]: orig_rows += exact; continue
        general += exact; gen_names.append(r["dataset"])
    out = {"plate": plate, "scanned": len(resources), "failed_resources": failed,
           "matched_datasets": len(datasets), "summary": None, "ownership": None,
           "originality": None, "raw": datasets,
           "general_datasets": list(dict.fromkeys(gen_names))}
    if general:
        owner = pick(general, "baalut")
        sm = {"רכב": " ".join(x for x in (pick(general, "tozeret_nm"),
                                          pick(general, "kinuy_mishari", "degem_nm")) if x) or None,
              "שנת ייצור": pick(general, "shnat_yitzur"), "עלייה לכביש": pick(general, "moed_aliya_lakvish"),
              "סוג בעלות": owner, "תוקף רישיון": pick(general, "tokef_dt"),
              "מבחן אחרון": pick(general, "mivchan_acharon_dt"),
              "קילומטראז' בטסט": pick(general, "kilometer_test_aharon"),
              "צבע": pick(general, "tzeva_rechev"), "סוג דלק": pick(general, "sug_delek_nm")}
        out["summary"] = {k: v for k, v in sm.items() if v}
        out["non_private_current_owner"] = bool(owner) and not is_private(owner)
    if own_rows: out["ownership"] = ownership(own_rows)
    if orig_rows: out["originality"] = originality(orig_rows)
    return out

def to_text(o):
    L = [f"# רכב {o['plate']}",
         f"נסרקו {o['scanned']} מאגרים, התאמה מדויקת ב-{o['matched_datasets']}"
         + (f" ({o['failed_resources']} מאגרים לא ענו)" if o["failed_resources"] else "") + "."]
    if not o["matched_datasets"]: L.append("לא נמצאה רשומה תואמת במדויק."); return "\n".join(L)
    if o["summary"]:
        L.append("\n## עיקרי הנתונים"); L += [f"- {k}: {v}" for k, v in o["summary"].items()]
        if o.get("non_private_current_owner"):
            L.append("- ⚠️ סוג הבעלות הרשום אינו פרטי — שווה לברר מול המוכר.")
    w = o["ownership"]
    if w:
        L.append(f"\n## היסטוריית בעלות — {w['hands_count']} {'יד' if w['hands_count']==1 else 'ידיים'}")
        if w["dealer_periods"]: L.append(f"(+{w['dealer_periods']} תקופות אצל סוחר, לא נספרות כיד)")
        for h in w["timeline"]:
            tag = "סוחר" if h["is_dealer"] else f"יד {h['hand']}"
            L.append(f"- {tag}: {h['type']}, {h['period']}" + (" (נוכחי)" if h["current"] else ""))
        if w["non_private_in_history"]: L.append(f"- בעלות לא פרטית בהיסטוריה: {', '.join(w['non_private_in_history'])}")
    g = o["originality"]
    if g:
        L.append("\n## מקוריות ושינויים מדווחים")
        for k, t in (("first_registration","רישום ראשון"),("engine_number","מספר מנוע"),("km_last_test","קילומטראז' בטסט האחרון")):
            if g[k]: L.append(f"- {t}: {g[k]}")
        L.append(f"- שינויים שדווחו: {', '.join(g['reported_changes']) or 'לא דווחו שינויים'}")
        if g["originality_note"]: L.append(f"- ⚠️ מקוריות / שימוש קודם: {g['originality_note']}")
    L.append("\n## כל המאגרים")
    for ds in o["general_datasets"]:
        L.append(f"\n### {ds}")
        for r in o["raw"][ds][:12]:
            L += [f"- {label(k)}: {v}" for k, v in r.items() if not k.startswith("_") and s(v)]
            L.append("")
    return "\n".join(L)

def main(argv):
    args = [a for a in argv if not a.startswith("--")]
    plate = digits(args[0]) if args else ""
    if len(plate) < 5: print("הזן מספר רישוי מלא (5 ספרות ומעלה).", file=sys.stderr); return 1
    try: o = lookup(plate, refresh="--refresh" in argv)
    except NetErr as e: print(f"NETWORK_BLOCKED {e}", file=sys.stderr); return 2
    except ApiErr as e: print(f"API_ERROR {e}", file=sys.stderr); return 3
    print(json.dumps(o, ensure_ascii=False, indent=2) if "--json" in argv else to_text(o))
    return 0

if __name__ == "__main__": sys.exit(main(sys.argv[1:]))
