"""Salinan PIPELINE_DAG notebook untuk file DAG Airflow.

File DAG di-parse ulang oleh Airflow setiap beberapa detik, jadi tidak boleh meng-import core.py
(berat dan membuat folder). airflow_runner.check_dag_spec() memastikan salinan ini tetap sama
dengan PIPELINE_DAG di core.py; kalau berbeda, run gagal di prepare_run."""
PIPELINE_DAG = {
    "extract_crossref":     [],
    "extract_doaj":         [],
    "extract_fx":           [],
    "write_manifest":       ["extract_crossref", "extract_doaj", "extract_fx"],
    "raw_validation":       ["write_manifest"],
    "clean_crossref":       ["raw_validation"],
    "clean_doaj":           ["raw_validation"],
    "integration":          ["clean_crossref", "clean_doaj"],
    "load":                 ["integration"],
    "processed_validation": ["load"],
    "publish":              ["processed_validation"],
}
