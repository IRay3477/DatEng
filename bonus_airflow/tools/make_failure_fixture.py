"""Buat (atau hapus) snapshot FIXTURE untuk demo failure run di Airflow.

Fixture = salinan raw snapshot asli dengan satu kolom kunci DOAJ dihapus, diberi tanggal yang lebih baru
dari snapshot asli supaya run-nya bertipe normal dan menargetkan processed/. Hasil yang diharapkan:
raw_validation FAILED (cek "kolom kunci hilang"), semua task turunannya upstream_failed, processed/
tidak berubah, dan log/alert/quality report tetap ditulis oleh finalize_run.

INI DATA BUATAN untuk uji, bukan snapshot produksi. Folder fixture diberi file FIXTURE.txt dan
WAJIB dihapus setelah demo (opsi --remove), karena selama ada, snapshot asli dianggap backfill.

Pemakaian (dari folder bonus_airflow, dijalankan di dalam container Airflow):
    docker compose exec airflow-scheduler python /opt/airflow/tools/make_failure_fixture.py /opt/airflow/k5_data 2026-11-26 2026-11-27
    docker compose exec airflow-scheduler python /opt/airflow/tools/make_failure_fixture.py /opt/airflow/k5_data 2026-11-26 2026-11-27 --remove
"""
import argparse
import csv
import json
import shutil
from pathlib import Path

DROP_COLUMN = "Journal license"
SOURCES = ["crossref", "doaj", "fx_rates"]


def make(base, source, target):
    raw = base / "raw"
    for name in SOURCES:
        src, dst = raw / name / f"ingestion_date={source}", raw / name / f"ingestion_date={target}"
        if dst.exists():
            raise SystemExit(f"{dst} sudah ada; hapus dulu dengan --remove")
        shutil.copytree(src, dst)
        (dst / "FIXTURE.txt").write_text(f"Fixture uji failure, disalin dari {source}. Hapus setelah demo.\n")
    doaj = raw / "doaj" / f"ingestion_date={target}" / "doaj_journals.csv"
    with open(doaj, encoding="utf-8", errors="replace", newline="") as f:
        rows = list(csv.reader(f))
    drop = rows[0].index(DROP_COLUMN)
    with open(doaj, "w", encoding="utf-8", newline="") as f:
        csv.writer(f).writerows([row[:drop] + row[drop + 1:] for row in rows])
    manifest = json.loads((raw / "_manifests" / f"manifest_{source}.json").read_text(encoding="utf-8"))
    manifest["snapshot_date"] = target
    manifest["fixture"] = f"salinan {source} tanpa kolom DOAJ '{DROP_COLUMN}' (uji failure)"
    manifest["sources"]["doaj"]["size_bytes"] = doaj.stat().st_size
    (raw / "_manifests" / f"manifest_{target}.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"Fixture {target} dibuat dari {source} (kolom '{DROP_COLUMN}' dihapus).")


def remove(base, target):
    raw = base / "raw"
    for name in SOURCES:
        folder = raw / name / f"ingestion_date={target}"
        if folder.exists():
            if not (folder / "FIXTURE.txt").exists():
                raise SystemExit(f"{folder} bukan fixture (tidak ada FIXTURE.txt); tidak dihapus")
            shutil.rmtree(folder)
    manifest = raw / "_manifests" / f"manifest_{target}.json"
    if manifest.exists():
        if "fixture" not in json.loads(manifest.read_text(encoding="utf-8")):
            raise SystemExit(f"{manifest} bukan manifest fixture; tidak dihapus")
        manifest.unlink()
    print(f"Fixture {target} dihapus.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("base", type=Path)
    parser.add_argument("source")
    parser.add_argument("target")
    parser.add_argument("--remove", action="store_true")
    args = parser.parse_args()
    remove(args.base, args.target) if args.remove else make(args.base, args.source, args.target)
