"""Find recent IST papers that are tools, testbeds, or measurement studies."""
import json
import urllib.parse
import urllib.request

ISSN = "0950-5849"
QUERIES = [
    "tool framework experiment",
    "testbed benchmark measurement",
    "reproducibility empirical software",
    "software visualization tool",
    "experiment replication package",
]


def fetch(url):
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "stream-viz-ist/1.0 (mailto:zhaolei@neusoft.edu.cn)"},
    )
    with urllib.request.urlopen(req, timeout=60) as response:
        return json.load(response)


seen = {}
for query in QUERIES:
    params = urllib.parse.urlencode({
        "query": query,
        "filter": "from-pub-date:2021-01-01,type:journal-article",
        "rows": "8",
        "select": "DOI,title,author,issued,URL,abstract",
    })
    url = f"https://api.crossref.org/journals/{ISSN}/works?{params}"
    data = fetch(url)
    print("QUERY", query)
    for item in data["message"]["items"]:
        title = " ".join(item.get("title") or [])
        year = (item.get("issued") or {}).get("date-parts", [[None]])[0][0]
        doi = item.get("DOI")
        print(f"  {year} | {title}")
        print(f"    https://doi.org/{doi}")
        seen[doi] = {"year": year, "title": title, "doi": doi, "abstract": item.get("abstract")}
    print()

out = r"D:\projects\stream-viz\paper\ist\_peer_candidates.json"
with open(out, "w", encoding="utf-8") as handle:
    json.dump(list(seen.values()), handle, indent=2)
print("saved", len(seen))
