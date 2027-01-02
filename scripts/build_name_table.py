"""
Rebuilds orpheus_engine/defs/name_gender/first_names.tsv.gz. Run from the repo root:

    python scripts/build_name_table.py

Sources:
- UCI "Gender by Name" (CC BY 4.0), names with at least 20 records. Used first.
- WGND 2.0, the World Gender-Name Dictionary from WIPO (CC0 1.0, https://doi.org/10.7910/DVN/MSEGSJ),
  for every name UCI doesn't cover. Each country counts equally.
- Wikidata (CC0), only for non-Latin spellings the two above don't have: first names of people from Arab
  countries and Iran, given names used by people from Japan, and given-name entries in other scripts.
  These are live queries, so this part can change between rebuilds.

The output is `name<TAB>F|M|N` lines sorted by UTF-8 bytes, which names.py binary searches.
Takes several minutes, mostly Wikidata queries. Needs `sort` on the PATH.
"""
import csv
import gzip
import io
import itertools
import os
import subprocess
import tempfile
import time
import unicodedata
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path

UCI_URL = "https://archive.ics.uci.edu/static/public/591/gender+by+name.zip"
# The name-country-gender file of WGND 2.0, from WIPO's own repository (Harvard Dataverse rate limits scripts)
WGND_URL = "https://raw.githubusercontent.com/IES-platform/r4r_gender/main/genderit/python/dictionaries/d1.csv.gz"
OUTPUT = Path("orpheus_engine/defs/name_gender/first_names.tsv.gz")
THRESHOLD = 0.75
UCI_MIN_RECORDS = 20

WIKIDATA_URL = "https://query.wikidata.org/sparql"
USER_AGENT = "name-table-build/1.0 (https://github.com/hackclub/data-warehouse)"
# Wikidata country ids, with the label language to read
PEOPLE = [(country, "ar") for country in (
    "Q79", "Q851", "Q796", "Q858", "Q810", "Q822", "Q1028", "Q262", "Q948", "Q805", "Q878", "Q817", "Q1049",
)] + [("Q794", "fa")]
MIN_PEOPLE = 2
LABEL_LANGUAGES = ("fa", "ur", "he", "bn", "th", "ja", "ko", "el")
GENDER_ITEMS = {"Q6581097": "M", "Q6581072": "F"}
NAME_TYPES = {"Q12308941": "M", "Q11879590": "F", "Q3409032": "N"}
# Titles and nicknames that start a person's label but aren't first names
NOT_NAMES = {"الشيخ", "الشيخة", "الأمير", "الأميرة", "الملك", "الملكة", "السيد", "السيدة", "الدكتور", "أبو", "ابو", "أم", "ام", "بن", "ابن"}


def normalize(name):
    return unicodedata.normalize("NFC", name).lower()


def label(female_share):
    if female_share >= THRESHOLD:
        return "F"
    if 1 - female_share >= THRESHOLD:
        return "M"
    return "N"


def uci_names():
    counts = {}
    with urllib.request.urlopen(UCI_URL) as response:
        archive = zipfile.ZipFile(io.BytesIO(response.read()))
    with archive.open("name_gender_dataset.csv") as f:
        for row in csv.DictReader(io.TextIOWrapper(f, "utf-8-sig")):
            entry = counts.setdefault(normalize(row["Name"]), {"F": 0, "M": 0})
            entry[row["Gender"]] += int(row["Count"])
    return {
        name: label(c["F"] / (c["F"] + c["M"]))
        for name, c in counts.items()
        if c["F"] + c["M"] >= UCI_MIN_RECORDS
    }


def add_wgnd_names(table, workdir):
    download = workdir / "wgnd.csv.gz"
    urllib.request.urlretrieve(WGND_URL, download)
    unsorted, by_name = workdir / "unsorted.tsv", workdir / "sorted.tsv"
    with gzip.open(download, "rt", encoding="utf-8", newline="") as source, unsorted.open("w", encoding="utf-8") as out:
        for row in csv.DictReader(source):
            name = normalize(row["name"])
            # Lookups use one word. Single characters are only kept for scripts like Chinese.
            if name.split() != [name] or not any(c.isalpha() for c in name) or (len(name) < 2 and name < "\u3000"):
                continue
            out.write(f"{name}\t{row['code']}\t{row['gender']}\t{row['wgt']}\n")
    subprocess.run(["sort", "-t", "\t", "-k1,1", "-T", str(workdir), "-o", str(by_name), str(unsorted)],
                   check=True, env={"LC_ALL": "C", "PATH": "/usr/bin:/bin"})
    with by_name.open(encoding="utf-8", newline="\n") as f:
        rows = (line.rstrip("\n").split("\t") for line in f)
        for name, group in itertools.groupby(rows, key=lambda r: r[0]):
            if name in table:
                continue
            countries = {}
            for _, country, gender, weight in group:
                if gender in ("F", "M"):
                    countries.setdefault(country, {"F": 0.0, "M": 0.0})[gender] += float(weight or 0)
            shares = [w["F"] / (w["F"] + w["M"]) for w in countries.values() if w["F"] + w["M"] > 0]
            if shares:
                table[name] = label(sum(shares) / len(shares))


def wikidata(key, query):
    """Rows of (label, item id). Set WIKIDATA_CACHE to a folder to reuse downloads between runs."""
    cache = os.environ.get("WIKIDATA_CACHE")
    path = Path(cache, f"{key}.tsv") if cache else None
    if path and path.exists():
        body = path.read_bytes()
    else:
        request = urllib.request.Request(
            f"{WIKIDATA_URL}?{urllib.parse.urlencode({'query': query})}",
            headers={"User-Agent": USER_AGENT, "Accept": "text/tab-separated-values"},
        )
        for attempt in range(3):
            try:
                with urllib.request.urlopen(request, timeout=90) as response:
                    body = response.read()
                # A query that times out server-side still returns 200, with a stack trace after partial rows
                if b"java.util.concurrent.TimeoutException" in body:
                    raise TimeoutError(f"Wikidata query {key} timed out")
                break
            except Exception:
                if attempt == 2:
                    raise
                time.sleep(30)
        if path:
            path.write_bytes(body)
    for line in body.decode("utf-8").split("\n")[1:]:
        if line.startswith('"'):
            label, item = line.split("\t")
            yield normalize(label[1:label.rindex('"')]), item.strip().rstrip(">").rsplit("/", 1)[-1]


def is_other_script(name):
    letters = [c for c in name if c.isalpha()]
    return bool(letters) and not any("LATIN" in unicodedata.name(c, "") for c in letters)


def add_wikidata_names(table):
    found = {}

    def count(key, query, genders):
        for label_text, item in wikidata(key, query):
            words = label_text.split()
            # Only people's labels are full names; a given-name entry with spaces isn't usable
            if not words or item not in genders or (genders is NAME_TYPES and len(words) > 1):
                continue
            name = words[0]
            if is_other_script(name) and name not in NOT_NAMES:
                found.setdefault(name, {"F": 0, "M": 0, "N": 0})[genders[item]] += 1

    def add(minimum):
        for name, c in found.items():
            total = c["F"] + c["M"] + c["N"]
            if total >= minimum and name not in table:
                if c["F"] + c["M"] == 0 or c["N"] > max(c["F"], c["M"]):
                    table[name] = "N"
                else:
                    table[name] = label(c["F"] / (c["F"] + c["M"]))
        found.clear()

    # People first: counts say more than a single given-name entry
    for country, language in PEOPLE:
        count(f"p_{country}", f'SELECT ?l ?g WHERE {{ ?p wdt:P27 wd:{country}; wdt:P31 wd:Q5; wdt:P21 ?g; '
              f'rdfs:label ?l. FILTER(LANG(?l)="{language}") }}', GENDER_ITEMS)
    add(MIN_PEOPLE)
    count("jp", 'SELECT ?l ?g WHERE { ?p wdt:P27 wd:Q17; wdt:P735 ?n; wdt:P21 ?g. ?n rdfs:label ?l. '
          'FILTER(LANG(?l)="ja") }', GENDER_ITEMS)
    add(1)
    for language in LABEL_LANGUAGES:
        count(language, 'SELECT ?l ?t WHERE { VALUES ?t {wd:Q12308941 wd:Q11879590 wd:Q3409032} '
              f'?n wdt:P31 ?t; rdfs:label ?l. FILTER(LANG(?l)="{language}") }}', NAME_TYPES)
    add(1)
    # Arabic is often typed without hamza or vowel marks
    for name in [n for n in table if "ARABIC" in unicodedata.name(n[0], "")]:
        plain = "".join(c for c in unicodedata.normalize("NFKD", name) if not unicodedata.combining(c))
        if plain:
            table.setdefault(plain, table[name])


def main():
    table = uci_names()
    print(f"UCI: {len(table):,} names")
    with tempfile.TemporaryDirectory() as workdir:
        add_wgnd_names(table, Path(workdir))
    print(f"With WGND: {len(table):,} names")
    add_wikidata_names(table)
    lines = "".join(f"{name}\t{table[name]}\n" for name in sorted(table, key=str.encode))
    OUTPUT.write_bytes(gzip.compress(lines.encode("utf-8"), 9, mtime=0))
    print(f"Wrote {len(table):,} names to {OUTPUT}")


if __name__ == "__main__":
    main()
