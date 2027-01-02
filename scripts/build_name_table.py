"""
Rebuilds orpheus_engine/defs/name_gender/first_names.tsv.gz. Run from the repo root:

    python scripts/build_name_table.py

Sources:
- UCI "Gender by Name" (CC BY 4.0), names with at least 20 records. Used first.
- WGND 2.0, the World Gender-Name Dictionary from WIPO (CC0 1.0, https://doi.org/10.7910/DVN/MSEGSJ),
  for every name UCI doesn't cover. Each country counts equally.

The output is `name<TAB>F|M|N` lines sorted by UTF-8 bytes, which names.py binary searches.
Takes under a minute. Needs `sort` on the PATH.
"""
import csv
import gzip
import io
import itertools
import subprocess
import tempfile
import unicodedata
import urllib.request
import zipfile
from pathlib import Path

UCI_URL = "https://archive.ics.uci.edu/static/public/591/gender+by+name.zip"
# The name-country-gender file of WGND 2.0, from WIPO's own repository (Harvard Dataverse rate limits scripts)
WGND_URL = "https://raw.githubusercontent.com/IES-platform/r4r_gender/main/genderit/python/dictionaries/d1.csv.gz"
OUTPUT = Path("orpheus_engine/defs/name_gender/first_names.tsv.gz")
THRESHOLD = 0.75
UCI_MIN_RECORDS = 20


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


def main():
    table = uci_names()
    print(f"UCI: {len(table):,} names")
    with tempfile.TemporaryDirectory() as workdir:
        add_wgnd_names(table, Path(workdir))
    lines = "".join(f"{name}\t{table[name]}\n" for name in sorted(table, key=str.encode))
    OUTPUT.write_bytes(gzip.compress(lines.encode("utf-8"), 9, mtime=0))
    print(f"Wrote {len(table):,} names to {OUTPUT}")


if __name__ == "__main__":
    main()
