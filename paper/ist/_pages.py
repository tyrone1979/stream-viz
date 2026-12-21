import json
import re
import urllib.request
from pathlib import Path

dois = [
    "10.1016/j.infsof.2024.107572",
    "10.1016/j.infsof.2026.108343",
    "10.1016/j.infsof.2024.107427",
    "10.1016/j.infsof.2022.106989",
    "10.1016/j.infsof.2022.107007",
    "10.1016/j.infsof.2022.106870",
]
out = Path(r"D:\projects\stream-viz\paper\ist\_pdfs")
out.mkdir(exist_ok=True)
for doi in dois:
    meta_url = "https://api.unpaywall.org/v2/" + doi + "?email=zhaolei@neusoft.edu.cn"
    req = urllib.request.Request(meta_url, headers={"User-Agent": "stream-viz-pages/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=40) as response:
            meta = json.load(response)
    except Exception as exc:
        print(doi, "UNPAYWALL", type(exc).__name__, exc)
        continue
    loc = meta.get("best_oa_location") or {}
    url = loc.get("url_for_pdf") or loc.get("url")
    print(doi, "oa", bool(url), url)
    if not url:
        continue
    name = doi.split("/")[-1] + ".pdf"
    dest = out / name
    try:
        pdf_req = urllib.request.Request(url, headers={"User-Agent": "stream-viz-pages/1.0"})
        with urllib.request.urlopen(pdf_req, timeout=60) as response:
            data = response.read()
        dest.write_bytes(data)
        pages = len(re.findall(rb"/Type\s*/Page\b", data))
        print(" ", dest.name, "bytes", len(data), "page-markers", pages)
    except Exception as exc:
        print(" ", "DOWNLOAD", type(exc).__name__, exc)
