"""Ekspor kode pipeline dari notebook final ke modul Python untuk Airflow.

Pemakaian:
    python tools/export_from_notebook.py <path notebook final> dags/k5_pipeline/core.py

Aturan ekspor (supaya logika tetap sama dengan notebook final):
1. Hanya sel library yang diambil (CELLS di bawah). Sel walkthrough, profiling, uji, dan evidence tidak ikut.
2. Dari sel tersebut hanya definisi yang diambil: import, def, class, assert, assignment konstanta,
   dan loop mkdir di sel konfigurasi. Semua print/display di level atas dan assignment yang
   menjalankan walkthrough (mis. df_crossref_raw = load_raw(SNAPSHOT_DATE)) dibuang.
3. Bagian khas Colab diganti lewat PATCHES (dicatat di README):
   - mount Google Drive  -> BASE_DIR dari environment variable K5_BASE_DIR
   - LOCAL_WORK_DIR "work" relatif -> BASE_DIR / "work" (dipakai bersama oleh semua proses task Airflow)
   - display() milik notebook -> fungsi pengganti yang mencetak tabel ke log task
Setiap patch harus cocok tepat satu kali; kalau notebook berubah dan patch tidak cocok, ekspor gagal.
"""
import ast
import json
import sys
from pathlib import Path

# Sel kode library di notebook final (indeks sel, 0-based) dan judul bagiannya
CELLS = {
    4: "import", 8: "konfigurasi", 10: "helper extract + retry", 12: "aturan 1 snapshot = 1 hari",
    14: "extract Crossref", 16: "extract DOAJ", 18: "extract kurs", 19: "manifest",
    23: "baca raw", 25: "raw validation", 61: "cleaning Crossref", 63: "cleaning DOAJ",
    67: "integrasi", 78: "load + publish", 81: "read-back + quality gate", 84: "PIPELINE_DAG",
    86: "identitas run", 88: "TaskTracker", 89: "fungsi task + run_pipeline",
    91: "monitoring + alert", 92: "run metadata",
}
WALKTHROUGH_CALLS = {"load_raw", "validate_raw", "clean_crossref", "clean_doaj", "integrate"}
KEEP_LOOPS = {8}   # loop mkdir folder raw/staging/logs di sel konfigurasi

HEADER = '''"""Kode pipeline Kelompok 5, diekspor otomatis dari notebook final oleh tools/export_from_notebook.py.
JANGAN diedit manual: ubah notebook lalu jalankan ekspor ulang."""
import os
from pathlib import Path


def display(obj):
    """Pengganti display() Jupyter: tabel dicetak ke log task Airflow."""
    print(obj.to_string() if hasattr(obj, "to_string") else obj)


BASE_DIR = Path(os.environ.get("K5_BASE_DIR", "/opt/airflow/k5_data"))
BASE_DIR.mkdir(parents=True, exist_ok=True)
'''

PATCHES = [
    ('LOCAL_WORK_DIR = Path("work")', 'LOCAL_WORK_DIR = BASE_DIR / "work"'),
]


def keep(node, cell):
    if isinstance(node, (ast.Import, ast.ImportFrom, ast.FunctionDef, ast.ClassDef, ast.Assert)):
        return True
    if isinstance(node, ast.For):
        return cell in KEEP_LOOPS
    if isinstance(node, ast.Assign):
        call = node.value.func if isinstance(node.value, ast.Call) else None
        name = getattr(call, "id", None)
        return name not in WALKTHROUGH_CALLS
    return False   # Expr (print/display), Try (mount Drive), dll.


def export(notebook_path, out_path):
    cells = json.loads(Path(notebook_path).read_text(encoding="utf-8"))["cells"]
    parts, dropped = [HEADER], []
    for index, title in CELLS.items():
        cell = cells[index]
        assert cell["cell_type"] == "code", f"sel {index} bukan sel kode"
        source = "".join(cell["source"])
        tree = ast.parse(source)
        kept = []
        for node in tree.body:
            segment = ast.get_source_segment(source, node)
            if keep(node, index):
                kept.append(segment)
            else:
                dropped.append((index, segment.splitlines()[0][:80]))
        parts.append(f"\n# {'=' * 20} sel {index}: {title}\n" + "\n\n".join(kept) + "\n")
    code = "\n".join(parts)
    for old, new in PATCHES:
        assert code.count(old) == 1, f"patch tidak cocok tepat satu kali: {old}"
        code = code.replace(old, new)
    ast.parse(code)
    Path(out_path).write_text(code, encoding="utf-8")
    print(f"Ditulis: {out_path} ({len(code.splitlines())} baris), {len(dropped)} statement walkthrough dibuang")
    return dropped


if __name__ == "__main__":
    export(sys.argv[1], sys.argv[2])
