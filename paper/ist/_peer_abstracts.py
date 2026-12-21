"""Pull verified metadata and abstracts for six IST papers."""
import json
import urllib.request

DOIS = [
    "10.1016/j.infsof.2024.107572",
    "10.1016/j.infsof.2026.108343",
    "10.1016/j.infsof.2024.107427",
    "10.1016/j.infsof.2022.106989",
    "10.1016/j.infsof.2022.107007",
    "10.1016/j.infsof.2022.106870",
]


def get(url):
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "stream-viz-ist/1.0 (mailto:zhaolei@neusoft.edu.cn)"},
    )
    with urllib.request.urlopen(req, timeout=60) as response:
        return json.load(response)


rows = []
for doi in DOIS:
    data = get(f"https://api.crossref.org/works/{doi}")["message"]
    authors = []
    for person in data.get("author") or []:
        authors.append(" ".join(x for x in (person.get("given"), person.get("family")) if x))
    issued = (data.get("issued") or {}).get("date-parts", [[None]])[0]
    row = {
        "doi": data.get("DOI"),
        "title": " ".join(data.get("title") or []),
        "container": " ".join(data.get("container-title") or []),
        "year": issued[0],
        "volume": data.get("volume"),
        "page": data.get("page"),
        "authors": authors,
        "url": data.get("URL"),
        "abstract": data.get("abstract"),
    }
    rows.append(row)
    print(row["year"], row["title"])
    print(" ", row["container"], row["volume"], row["page"])
    print(" ", ", ".join(authors[:6]))
    print()

path = r"D:\projects\stream-viz\paper\ist\_peer_selected.json"
with open(path, "w", encoding="utf-8") as handle:
    json.dump(rows, handle, indent=2, ensure_ascii=False)
print("wrote", path)
