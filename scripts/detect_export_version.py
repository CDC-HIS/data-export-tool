#!/usr/bin/env python3
"""

Usage
-----
    python3 scripts/detect_export_version.py <path> [<path> ...]


Report columns
--------------
Source, Region, FacilityName, HMISCode, ReportMonth, ReportYear, Format, Version

Options:
  --csv-out PATH   also write the per-file results as a CSV report
"""
import argparse
import csv
import hashlib
import io
import os
import re
import sys
import zipfile

TARGET_REPORT = "Tx_Curr_HVL_LineList"
NEW_MARKER_COLUMN = "follow_up_status_text"
SOURCE_SYSTEM = "EthioHRI"
REPORT_COLUMNS = ["Source", "Region", "FacilityName", "HMISCode", "ReportMonth", "ReportYear", "Format", "Version"]


def parse_filename(csv_filename: str):
    stem = os.path.basename(csv_filename)
    if stem.lower().endswith(".csv"):
        stem = stem[:-4]
    parts = stem.split("_")
    if len(parts) < 4:
        return None
    facility = parts[-3]
    month = parts[-2]
    year = parts[-1]
    return facility, month, year


def is_target_csv(name: str) -> bool:
    return os.path.basename(name).startswith(TARGET_REPORT)


def iter_target_csvs(path):
    if os.path.isdir(path):
        for root, _dirs, files in os.walk(path):
            for fname in sorted(files):
                full = os.path.join(root, fname)
                if fname.lower().endswith(".zip"):
                    yield from _iter_zip_path(full, [full])
                elif fname.lower().endswith(".csv") and is_target_csv(fname):
                    with open(full, "rb") as f:
                        yield [full], f.read()
        return

    if path.lower().endswith(".zip"):
        yield from _iter_zip_path(path, [path])
    elif path.lower().endswith(".csv") and is_target_csv(path):
        with open(path, "rb") as f:
            yield [path], f.read()
    else:
        print(f"WARN: skipping unrecognized path: {path}", file=sys.stderr)


def _iter_zip_path(zip_path, chain):
    try:
        with zipfile.ZipFile(zip_path) as zf:
            yield from _iter_zip_members(zf, chain)
    except zipfile.BadZipFile:
        print(f"WARN: not a valid zip, skipping: {' > '.join(chain)}", file=sys.stderr)


def _iter_zip_bytes(zip_bytes, chain):
    try:
        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
            yield from _iter_zip_members(zf, chain)
    except zipfile.BadZipFile:
        print(f"WARN: not a valid zip, skipping: {' > '.join(chain)}", file=sys.stderr)


def _iter_zip_members(zf, chain):
    for member in zf.namelist():
        base = os.path.basename(member)
        if not base:
            continue
        if base.lower().endswith(".zip"):
            yield from _iter_zip_bytes(zf.read(member), chain + [member])
        elif base.lower().endswith(".csv") and is_target_csv(base):
            yield chain + [member], zf.read(member)


def evaluate_csv(csv_bytes: bytes):
    reader = csv.DictReader(io.StringIO(csv_bytes.decode("utf-8-sig")))
    fieldnames = reader.fieldnames or []

    if not fieldnames:
        return {"Format": "Invalid", "Version": "", "Region": "", "FacilityName": "", "HMISCode": ""}

    version = "18" if NEW_MARKER_COLUMN in fieldnames else "pre-18"
    first_row = next(reader, None) or {}
    return {
        "Format": "Valid",
        "Version": version,
        "Region": first_row.get("Region", ""),
        "FacilityName": first_row.get("Facility", ""),
        "HMISCode": first_row.get("HMISCode", ""),
    }


def filename_hint(chain):
    haystack = " ".join(chain)
    matches = re.findall(r"packaged(\d*)", haystack, re.IGNORECASE)
    if not matches:
        return "no version token in path"
    numbered = [m for m in matches if m]
    if numbered:
        return f"path mentions packaged{numbered[0]}"
    return "path mentions 'packaged' with no number"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("paths", nargs="+", help="zip file(s) and/or directories to scan")
    parser.add_argument("--csv-out", help="write per-file results to this CSV path")
    args = parser.parse_args()

    results = []
    seen_content = {}  # sha256(csv bytes) -> first source path that produced it
    for path in args.paths:
        if not os.path.exists(path):
            print(f"WARN: path does not exist, skipping: {path}", file=sys.stderr)
            continue
        for chain, data in iter_target_csvs(path):
            leaf = chain[-1]
            parsed = parse_filename(leaf)
            source_label = " > ".join(chain)
            if parsed is None:
                print(f"WARN: unexpected filename format, skipping: {source_label}", file=sys.stderr)
                continue

            # The same report commonly exists on disk more than once with
            # byte-identical content -- e.g. import.py extracts a zip's CSVs
            # into the same folder without deleting the zip, so both the zip
            # and the loose CSV are found here. Count each distinct report
            # once, keyed by content rather than by where it happened to sit.
            digest = hashlib.sha256(data).hexdigest()
            if digest in seen_content:
                print(f"INFO: duplicate content, skipping: {source_label}\n"
                      f"      (same as: {seen_content[digest]})", file=sys.stderr)
                continue
            seen_content[digest] = source_label

            _facility, month, year = parsed
            evaluated = evaluate_csv(data)
            row = {
                "Source": SOURCE_SYSTEM,
                "Region": evaluated["Region"],
                "FacilityName": evaluated["FacilityName"],
                "HMISCode": evaluated["HMISCode"],
                "ReportMonth": month,
                "ReportYear": year,
                "Format": evaluated["Format"],
                "Version": evaluated["Version"],
            }
            row["_source_path"] = source_label
            row["_filename_hint"] = filename_hint(chain)
            results.append(row)

    if not results:
        print("No Tx_Curr_HVL_LineList CSVs found under the given path(s).")
        return

    header = "\t".join(REPORT_COLUMNS)
    print(header)
    for r in results:
        print("\t".join(str(r[col]) for col in REPORT_COLUMNS))
        print(f"  source        : {r['_source_path']}")
        print(f"  filename hint : {r['_filename_hint']}")

    new_count = sum(1 for r in results if r["Version"] == "18")
    old_count = sum(1 for r in results if r["Version"] == "pre-18")
    invalid_count = sum(1 for r in results if r["Format"] == "Invalid")
    print(f"\n--- summary: {len(results)} file(s) scanned | "
          f"{new_count} confirmed 1.8+ | {old_count} confirmed pre-1.8 | {invalid_count} invalid ---")

    if args.csv_out:
        csv_out_path = args.csv_out
        if os.path.isdir(csv_out_path):
            csv_out_path = os.path.join(csv_out_path, "export_version_report.csv")
        with open(csv_out_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=REPORT_COLUMNS)
            writer.writeheader()
            for r in results:
                writer.writerow({col: r[col] for col in REPORT_COLUMNS})
        print(f"Wrote CSV report: {csv_out_path}")


if __name__ == "__main__":
    main()
