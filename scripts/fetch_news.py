#!/usr/bin/env python3
"""Fetch RSS/Atom feeds, tag country and topic, merge near-duplicates, write data/news.json.
Standard library only, so the workflow needs no pip install."""
import argparse, html, json, os, re, sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET

UA = "DatelineBot/1.0 (news headline aggregator; contact: you@example.com)"  # TODO: put your contact
MAX_AGE_DAYS, MAX_PER_FEED, MAX_TOTAL = 7, 40, 1500

# Country detection by name. Codes must match the ones in index.html (the C table).
GAZ = {
 "US": ["united states","u.s.","u.s.a.","american","americans","washington","white house","congress","pentagon","wall street"],
 "CA": ["canada","canadian","canadians","ottawa","toronto","quebec","ontario","british columbia","alberta"],
 "MX": ["mexico","mexican","mexicans"],
 "BR": ["brazil","brazilian","brasilia","são paulo","sao paulo","rio de janeiro"],
 "AR": ["argentina","argentine","argentinian","buenos aires"],
 "CO": ["colombia","colombian","bogota","bogotá"],
 "GB": ["britain","british","united kingdom","u.k.","uk","england","scotland","wales","london","downing street"],
 "DE": ["germany","german","germans","berlin","bundestag"],
 "FR": ["france","french","paris"],
 "NG": ["nigeria","nigerian","lagos","abuja"],
 "KE": ["kenya","kenyan","nairobi"],
 "ZA": ["south africa","south african","johannesburg","cape town","pretoria"],
 "EG": ["egypt","egyptian","cairo","suez"],
 "IN": ["india","indian","new delhi","delhi","mumbai","bengaluru"],
 "JP": ["japan","japanese","tokyo"],
 "CN": ["china","chinese","beijing","shanghai","hong kong"],
 "ID": ["indonesia","indonesian","jakarta"],
 "AE": ["united arab emirates","uae","emirati","dubai","abu dhabi"],
 "AU": ["australia","australian","sydney","melbourne","canberra"],
 "NZ": ["new zealand","auckland","wellington"],
}
# Extra names for countries outside the hand-tuned list above (demonyms, big cities, alternative spellings).
ALIASES = """TR:türkiye,turkiye,turkish,istanbul,ankara;IL:israel,israeli,tel aviv;PS:palestinian,palestinians,palestine,gaza,west bank;
UA:ukraine,ukrainian,ukrainians,kyiv,kiev;RU:russia,russian,russians,kremlin,moscow;IR:iran,iranian,iranians,tehran;IQ:iraq,iraqi,iraqis,baghdad;
SY:syria,syrian,syrians,damascus;SA:saudi arabia,saudi,riyadh;PK:pakistan,pakistani,islamabad,karachi;AF:afghanistan,afghan,kabul,taliban;
KR:south korea,south korean,seoul;KP:north korea,north korean,pyongyang;TW:taiwan,taiwanese,taipei;PH:philippines,philippine,filipino,manila;
VN:vietnam,vietnamese,hanoi;TH:thailand,thai,bangkok;MY:malaysia,malaysian,kuala lumpur;SG:singapore,singaporean;BD:bangladesh,bangladeshi,dhaka;
LK:sri lanka,sri lankan,colombo;NP:nepal,nepali,kathmandu;MM:myanmar,burma,burmese;KZ:kazakhstan,kazakh;UZ:uzbekistan,uzbek;
ET:ethiopia,ethiopian,addis ababa;SD:sudan,sudanese,khartoum;SS:south sudan;SO:somalia,somali,mogadishu;UG:uganda,ugandan,kampala;TZ:tanzania,tanzanian;
GH:ghana,ghanaian,accra;SN:senegal,senegalese,dakar;CI:ivory coast,côte d'ivoire,cote d'ivoire,abidjan;CM:cameroon,cameroonian;
CD:dr congo,democratic republic of the congo,congolese,kinshasa;ZW:zimbabwe,zimbabwean,harare;ZM:zambia,zambian;MA:morocco,moroccan,rabat;
DZ:algeria,algerian,algiers;TN:tunisia,tunisian,tunis;LY:libya,libyan,tripoli;JO:jordanian,amman;LB:lebanon,lebanese,beirut;QA:qatar,qatari,doha;
KW:kuwait,kuwaiti;OM:omani,muscat;YE:yemen,yemeni;GR:greece,greek,athens;IT:italy,italian,italians,rome;ES:spain,spanish,madrid;PT:portugal,portuguese,lisbon;
NL:netherlands,dutch,amsterdam,the hague;BE:belgium,belgian,brussels;CH:switzerland,swiss,zurich,geneva;AT:austria,austrian,vienna;PL:poland,polish,warsaw;
SE:sweden,swedish,stockholm;NO:norway,norwegian,oslo;DK:denmark,danish,copenhagen;FI:finland,finnish,helsinki;IE:ireland,irish,dublin;
CZ:czechia,czech republic,czech,prague;HU:hungary,hungarian,budapest;RO:romania,romanian,bucharest;BG:bulgaria,bulgarian;RS:serbia,serbian,belgrade;
HR:croatia,croatian;BY:belarus,belarusian,minsk;GE:tbilisi,georgian government;AM:armenia,armenian,yerevan;AZ:azerbaijan,azerbaijani,baku;
CU:cuba,cuban,havana;VE:venezuela,venezuelan,caracas;PE:peru,peruvian;CL:chile,chilean;EC:ecuador,ecuadorian;BO:bolivia,bolivian;UY:uruguay,uruguayan;
PY:paraguay,paraguayan;HT:haiti,haitian;JM:jamaica,jamaican;PA:panama,panamanian;CR:costa rica,costa rican;GT:guatemala,guatemalan;
HN:honduras,honduran;NI:nicaragua,nicaraguan;SV:el salvador,salvadoran;DO:dominican republic;PG:papua new guinea;FJ:fiji,fijian;MN:mongolia,mongolian;
KH:cambodia,cambodian;LA:laos,laotian;BN:brunei;MV:maldives;IS:iceland,icelandic,reykjavik;LU:luxembourg;MT:malta,maltese;CY:cyprus,cypriot,nicosia;GN:guinean,conakry;GQ:equatorial guinea;GW:guinea-bissau;JO:jordan’s government"""
# Names that are also everyday words or US states: never matched on their own.
AMBIGUOUS = {"georgia", "jordan", "chad", "guinea", "victoria", "georgetown", "kingston", "santiago", "lima", "turkey stuffing"}
TERMS = {}   # lower-case phrase -> country code (first definition wins)

def add_terms(code, names):
    for n in names:
        n = n.strip().lower()
        if len(n) > 2 and n not in AMBIGUOUS and n not in TERMS: TERMS[n] = code

for code, names in GAZ.items(): add_terms(code, names)
for chunk in ALIASES.replace("\n", "").split(";"):
    if ":" in chunk:
        code, names = chunk.split(":", 1); add_terms(code.strip(), names.split(","))
KNOWN = set(GAZ) | {c for c in (t for t in TERMS.values())}

def load_stats(path):
    """Add every country's name and capital from data/stats.json (written by fetch_stats.py)."""
    global TERM_RE
    try:
        for code, e in json.load(open(path, encoding="utf-8")).get("countries", {}).items():
            KNOWN.add(code)
            add_terms(code, [(e.get("cname") or e.get("name", "")).split(",")[0], (e.get("capital") or "")])
        print(f"gazetteer: {len(KNOWN)} countries, {len(TERMS)} terms (from {path})")
    except Exception as ex:
        print(f"gazetteer: using built-in list only ({ex})", file=sys.stderr)
    TERM_RE = build_re()

def build_re():
    # longest phrase first, so "Papua New Guinea" wins over "Guinea" and "South Sudan" over "Sudan"
    ts = sorted(TERMS, key=len, reverse=True)
    return re.compile(r"(?<!\w)(?:%s)(?!\w)" % "|".join(re.escape(t) for t in ts), re.I)

TERM_RE = build_re()

TOPICS = {
 "Politics": "election parliament senate minister government president vote coalition law bill court treaty protest talks lawmakers",
 "Business": "economy inflation bank market markets stocks trade tariff company earnings rate rates jobs oil shares exports budget",
 "Tech": "ai artificial intelligence chip chips software tech cyber robot robots app startup data internet",
 "Sports": "match league cup goal tournament championship coach cricket football rugby olympic team squad tennis",
 "Health": "health hospital hospitals vaccine disease virus cancer doctors medical outbreak nurses patients",
 "Science": "scientists research study space nasa fossil telescope species physics discovery archaeologists",
 "Climate": "climate wildfire flood floods drought emissions renewable solar wind storm carbon heatwave",
}
TOPIC_RE = {t: re.compile(r"\b(?:%s)\b" % "|".join(w.replace(" ", r"\s") for w in ws.split()), re.I) for t, ws in TOPICS.items()}
STOP = set("a an the of to in on for and or at by with from as is are was were be after over amid says say new".split())

def local(tag): return tag.rsplit("}", 1)[-1]

def text_of(el, *names):
    for c in el:
        if local(c.tag) in names and (c.text or "").strip():
            return c.text.strip()
    return ""

def clean(s, limit=None):
    s = html.unescape(re.sub(r"<[^>]+>", " ", s or ""))
    s = re.sub(r"\s+", " ", s).strip()
    if limit and len(s) > limit:
        s = s[:limit].rsplit(" ", 1)[0].rstrip(",;:.") + "…"
    return s

def parse_date(s):
    if not s: return None
    try:
        d = parsedate_to_datetime(s)
    except Exception:
        try: d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        except Exception: return None
    if d.tzinfo is None: d = d.replace(tzinfo=timezone.utc)
    return d.astimezone(timezone.utc)

def parse_feed(xml_bytes):
    root = ET.fromstring(xml_bytes)
    for it in (e for e in root.iter() if local(e.tag) in ("item", "entry")):
        link = ""
        for c in it:
            if local(c.tag) == "link":
                link = c.get("href") or (c.text or "").strip()
                if link and c.get("rel") in (None, "alternate"): break
        yield {
            "title": clean(text_of(it, "title")),
            "url": link,
            "snippet": clean(text_of(it, "description", "summary", "content"), 220),
            "date": parse_date(text_of(it, "pubDate", "published", "updated", "date")),
            "cats": " ".join(clean(c.text or "") for c in it if local(c.tag) == "category"),
        }

def fetch(feed):
    try:
        req = Request(feed["url"], headers={"User-Agent": UA})
        with urlopen(req, timeout=20) as r:
            items = list(parse_feed(r.read()))[:MAX_PER_FEED]
        return feed, items
    except Exception as e:
        print(f"WARN {feed['name']}: {e}", file=sys.stderr)
        return feed, []

def story_country(title, snippet, home):
    for text in (title, snippet):
        counts, first = {}, {}
        for m in TERM_RE.finditer(text):
            code = TERMS[m.group(0).lower()]
            counts[code] = counts.get(code, 0) + 1; first.setdefault(code, m.start())
        if counts:
            return min(counts, key=lambda c: (-counts[c], first[c])), "text"
    return home, "publisher"

def topic_of(text, default):
    scores = {t: len(rx.findall(text)) for t, rx in TOPIC_RE.items()}
    t, n = max(scores.items(), key=lambda kv: kv[1])
    return t if n else (default or "General")

def tokens(t): return {w for w in re.findall(r"[a-z0-9]+", t.lower()) if w not in STOP and len(w) > 2}

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--feeds", default="feeds.json")
    ap.add_argument("--out", default="data/news.json")
    ap.add_argument("--min", type=int, default=20, help="fail if fewer articles than this")
    ap.add_argument("--stats", default="data/stats.json", help="country names and capitals (from fetch_stats.py) used to recognise every country")
    a = ap.parse_args()
    if os.path.exists(a.stats): load_stats(a.stats)
    else: print(f"gazetteer: {a.stats} not found, using built-in list only", file=sys.stderr)
    feeds = json.load(open(a.feeds, encoding="utf-8"))
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(days=MAX_AGE_DAYS)

    rows, seen_urls = [], set()
    with ThreadPoolExecutor(8) as ex:
        for feed, items in ex.map(fetch, feeds):
            for it in items:
                if not it["title"] or not it["url"] or it["url"] in seen_urls: continue
                d = it["date"] or now
                if d < cutoff or d > now + timedelta(hours=1): continue
                cc, geo = story_country(it["title"], it["snippet"], feed.get("country"))
                if cc not in KNOWN: continue
                seen_urls.add(it["url"])
                rows.append({"cc": cc, "topic": topic_of(f'{it["title"]} {it["snippet"]} {it["cats"]}', feed.get("topic")),
                             "title": it["title"], "source": feed["name"], "published": d.isoformat(timespec="minutes"),
                             "url": it["url"], "snippet": it["snippet"], "geo": geo, "_t": tokens(it["title"])})

    # Merge near-duplicate headlines (word overlap), keeping the oldest report as the lead.
    rows.sort(key=lambda r: r["published"])
    clusters = []
    for r in rows:
        for c in clusters:
            lead = c[0]
            if lead["cc"] == r["cc"] and r["_t"] and lead["_t"]:
                j = len(r["_t"] & lead["_t"]) / len(r["_t"] | lead["_t"])
                if j >= 0.6:
                    c.append(r); break
        else:
            clusters.append([r])
    out = []
    for c in clusters:
        lead = dict(c[0]); lead["also"] = len({x["source"] for x in c} - {lead["source"]})
        lead.pop("_t"); out.append(lead)
    out.sort(key=lambda r: r["published"], reverse=True)
    out = out[:MAX_TOTAL]

    if len(out) < a.min:
        sys.exit(f"Only {len(out)} articles (minimum {a.min}); not writing output so the last good site stays live.")
    json.dump({"generated": now.isoformat(timespec="minutes"), "articles": out},
              open(a.out, "w", encoding="utf-8"), ensure_ascii=False, separators=(",", ":"))
    print(f"Wrote {len(out)} articles from {len(feeds)} feeds to {a.out}")

if __name__ == "__main__":
    main()
