#!/usr/bin/env python3
"""Plate lookup against data.gov.il (CKAN) - a faithful port of
https://motigolda.github.io/free-car-info/ . Stdlib only.

usage: python3 free_car_info.py PLATE [--json] [--refresh]
exit codes: 0 ok (found or not; a few slow datasets count as failed_resources),
            1 bad input, 2 network blocked (data.gov.il unreachable), 3 API error
"""
import json, os, re, ssl, sys, time, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

API = "https://data.gov.il/api/3/action"
DISCOVERY_QUERY = "כלי רכב"
CONCURRENCY = 20
TIMEOUT = 8      # seconds per request; requests normally answer in < 1 s
RETRIES = 1      # one quick retry on a timeout / connection error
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
RECALL_INFO_PKG = "recall"   # "הודעות יצרני הרכב RECALL" - details per RECALL_ID, by model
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
    for attempt in range(RETRIES + 1):
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT, context=_ctx) as r:
                data = json.load(r)
            break
        except urllib.error.HTTPError as e:
            if e.code >= 500 and attempt < RETRIES: continue
            raise ApiErr(f"HTTP {e.code}: {url}")
        except (urllib.error.URLError, OSError, ValueError) as e:
            # 403 from a corporate/sandbox proxy surfaces as a tunnel error, not HTTPError
            if attempt < RETRIES: continue
            raise NetErr(f"{e}: {url}")
    if not data.get("success"): raise ApiErr(f"ckan success=false: {url}")
    return data["result"]

def discover(refresh=False):
    if not refresh and os.path.exists(CACHE) and time.time() - os.path.getmtime(CACHE) < CACHE_TTL:
        with open(CACHE, encoding="utf-8") as f: return json.load(f)
    try: res = ckan("package_search", {"q": DISCOVERY_QUERY, "rows": 100})
    except (NetErr, ApiErr):
        if os.path.exists(CACHE):   # stale list beats no list
            with open(CACHE, encoding="utf-8") as f: return json.load(f)
        raise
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
    hands.sort(key=lambda h: h["ts"])
    n = 0
    for i, h in enumerate(hands):
        h["is_dealer"] = h["type"] == "סוחר"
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

def up(rec): return {k.upper(): v for k, v in rec.items()}

def recall_info_resource():
    for r in ckan("package_show", {"id": RECALL_INFO_PKG}).get("resources") or []:
        if r.get("datastore_active"): return r["id"]

def recalls(open_rows, general, rid=None):
    def details(recall_id):
        if not rid: return {}
        try: recs = ckan("datastore_search", {"resource_id": rid, "limit": 1,
                         "filters": json.dumps({"RECALL_ID": int(recall_id)})}).get("records") or []
        except (ApiErr, NetErr, ValueError): return {}
        return up(recs[0]) if recs else {}
    out, open_ids = {"open": [], "model_history": None}, set()
    ups = [up(r) for r in open_rows]
    with ThreadPoolExecutor(CONCURRENCY) as ex:
        dets = list(ex.map(lambda u: details(u.get("RECALL_ID")), ups))
    for u, d in zip(ups, dets):
        open_ids.add(s(u.get("RECALL_ID")))
        out["open"].append({k: v for k, v in {
            "recall_id": s(u.get("RECALL_ID")), "opened": s(u.get("TAARICH_PTICHA")) or None,
            "kind": s(u.get("SUG_RECALL")) or None, "system": s(u.get("SUG_TAKALA")) or None,
            "description": s(u.get("TEUR_TAKALA")) or s(d.get("TEUR_TAKALA")) or None,
            "fix": s(d.get("OFEN_TIKUN")) or None, "importer": s(d.get("YEVUAN_TEUR")) or None,
            "phone": s(d.get("TELEPHONE")) or None, "website": s(d.get("WEBSITE")) or None}.items() if v})
    model, year = pick(general, "kinuy_mishari"), pick(general, "shnat_yitzur")
    if rid and model and year and year.isdigit():
        try: recs = ckan("datastore_search", {"resource_id": rid, "q": model, "limit": 500}).get("records") or []
        except (ApiErr, NetErr): recs = None
        if recs is not None:
            hist = []
            for r in map(up, recs):
                names = {t.strip() for t in re.split(r"[,/]", s(r.get("DEGEM")).upper())}
                y0, y1 = s(r.get("BUILD_BEGIN_A"))[:4], s(r.get("BUILD_END_A"))[:4]
                if model.upper() not in names or not (y0 and y1 and y0 <= year <= y1): continue
                hist.append({"recall_id": s(r.get("RECALL_ID")), "year": s(r.get("SHNAT_RECALL")),
                             "manufacturer": s(r.get("TOZAR_TEUR")), "models": s(r.get("DEGEM")),
                             "build_range": f"{y0}–{y1}", "description": s(r.get("TEUR_TAKALA")),
                             "fix": s(r.get("OFEN_TIKUN")), "open_for_this_plate": s(r.get("RECALL_ID")) in open_ids})
            out["model_history"] = sorted(hist, key=lambda h: h["year"])
    return out

def lookup(plate, refresh=False):
    resources = discover(refresh)
    def one(r):
        try: res = ckan("datastore_search", {"resource_id": r["id"], "q": plate, "limit": 50})
        except ApiErr: return "failed"
        except NetErr: return "neterr"   # one slow dataset must not sink the whole lookup
        return [x for x in res.get("records") or [] if is_real_match(x, plate)]
    with ThreadPoolExecutor(CONCURRENCY) as ex:
        rid_f = ex.submit(recall_info_resource)
        hits = list(ex.map(one, resources))
        try: rid = rid_f.result()
        except (ApiErr, NetErr): rid = None
    if resources and all(h == "neterr" for h in hits):
        raise NetErr(f"no dataset answered ({len(resources)} tried): {API}")
    failed = sum(h in ("failed", "neterr") for h in hits)
    general, own_rows, orig_rows, recall_rows, datasets, gen_names = [], [], [], [], {}, []
    for r, exact in zip(resources, hits):
        if not exact or exact in ("failed", "neterr"): continue
        datasets.setdefault(r["dataset"], []).extend(exact)
        if "baalut_dt" in exact[0]: own_rows += exact; continue
        if "shinui_mivne_ind" in exact[0]: orig_rows += exact; continue
        if "RECALL_ID" in up(exact[0]): recall_rows += exact; continue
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
    out["recalls"] = recalls(recall_rows, general, rid)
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
    rc = o.get("recalls")
    if rc:
        L.append(f"\n## ריקולים — {len(rc['open'])} פתוחים (לא בוצעו)")
        for r in rc["open"]:
            L.append(f"- ⚠️ ריקול {r['recall_id']}" + (f" ({r['opened']})" if r.get("opened") else "")
                     + f": {r.get('description') or r.get('system') or ''}")
            extra = ", ".join(x for x in (r.get("fix"), r.get("importer"), r.get("phone")) if x)
            if extra: L.append(f"  {extra}")
        if rc["model_history"]:
            L.append("- ריקולים שהוצאו לדגם ולשנת הייצור (התאמה משוערת, ייתכן שבוצעו):")
            L += [f"  - {h['recall_id']} ({h['year']}): {h['description']}" + (" [פתוח לרכב זה]" if h["open_for_this_plate"] else "")
                  for h in rc["model_history"]]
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
