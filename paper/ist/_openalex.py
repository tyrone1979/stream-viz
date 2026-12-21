"""Reconstruct public abstracts from OpenAlex for the six IST papers."""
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


def reconstruct(index):
    if not index:
        return ""
    words = [""] * (max(pos for positions in index.values() for pos in positions) + 1)
    for word, positions in index.items():
        for pos in positions:
            words[pos] = word
    return " ".join(words)


for doi in DOIS:
    work = get(f"https://api.openalex.org/works/doi:{doi}")
    abstract = reconstruct(work.get("abstract_inverted_index"))
    print("=" * 70)
    print(work.get("display_name"))
    print(work.get("publication_year"), work.get("host_venue", {}).get("display_name") or (work.get("primary_location") or {}).get("source", {}).get("display_name"))
    print(abstract[:1800])
    print()
