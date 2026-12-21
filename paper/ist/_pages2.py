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
    url = "https://api.semanticscholar.org/graph/v1/paper/DOI:" + doi + "?fields=title,openAccessPdf,externalIds"
    req = urllib.request.Request(url, headers={"User-Agent": "stream-viz-pages/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=40) as response:
            meta = json.load(response)
    except Exception as exc:
        print(doi, "S2", type(exc).__name__, exc)
        continue
    pdf = (meta.get("openAccessPdf") or {}).get("url")
    print(doi, meta.get("title"), pdf)
    if not pdf:
        continue
    name = doi.split("/")[-1] + ".pdf"
    dest = out / name
    try:
        pdf_req = urllib.request.Request(pdf, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(pdf_req, timeout=90) as response:
            data = response.read()
        if not data.startswith(b"%PDF"):
            print(" ", "not pdf", data[:80])
            continue
        dest.write_bytes(data)
        pages = len(re.findall(rb"/Type\s*/Page\b", data))
        print(" ", dest.name, len(data), "pages", pages)
    except Exception as exc:
        print(" ", "DOWNLOAD", type(exc).__name__, exc)
