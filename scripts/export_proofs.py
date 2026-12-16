#!/usr/bin/env python3
"""
Exporte les sorties clés des notebooks exécutés et du cluster dans screenshots/
pour constituer les preuves textuelles complémentaires aux captures d'écran UI.
"""
import json
from pathlib import Path
import subprocess
import urllib.request


def save_spark_master_json(out_dir: Path) -> None:
    try:
        with urllib.request.urlopen("http://spark-master:8080/json/", timeout=5) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        lines = [
            f"Master Status : {data.get('status')}",
            f"Cores Total   : {data.get('cores')} (Used: {data.get('coresused')})",
            f"Memory Total  : {data.get('memory')} MB (Used: {data.get('memoryused')} MB)",
            f"Workers Count : {len(data.get('workers', []))}",
        ]
        for w in data.get("workers", []):
            lines.append(
                f"  - {w.get('id')} | host={w.get('host')} | cores={w.get('cores')} | "
                f"memory={w.get('memory')}MB | state={w.get('state')}"
            )
        (out_dir / "01_spark_master.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    except Exception as exc:
        (out_dir / "01_spark_master.txt").write_text(f"Erreur API Spark Master: {exc}\n", encoding="utf-8")


def extract_notebook_outputs(nb_path: Path) -> str:
    nb = json.loads(nb_path.read_text(encoding="utf-8"))
    chunks = []
    for idx, cell in enumerate(nb.get("cells", [])):
        if cell.get("cell_type") != "code":
            continue
        outs = []
        for o in cell.get("outputs", []):
            if o.get("output_type") == "stream":
                outs.append("".join(o.get("text", [])))
            elif o.get("output_type") in ("execute_result", "display_data"):
                txt = o.get("data", {}).get("text/plain", [])
                if isinstance(txt, list):
                    txt = "".join(txt)
                outs.append(txt)
            elif o.get("output_type") == "error":
                outs.append(f"ERROR: {o.get('ename')}: {o.get('evalue')}")
        if outs:
            chunks.append(f"--- Cellule {idx} ---\n" + "\n".join(outs))
    return "\n\n".join(chunks)


def main() -> None:
    root = Path("/workspace") if Path("/workspace").exists() else Path(__file__).resolve().parent.parent
    out_dir = root / "screenshots"
    out_dir.mkdir(parents=True, exist_ok=True)

    save_spark_master_json(out_dir)

    mapping = {
        "02_spark_rdd.ipynb": "02_spark_rdd_outputs.txt",
        "03_spark_sql.ipynb": "03_explain_and_sql_outputs.txt",
        "04_graphframes.ipynb": "04_graphframes_outputs.txt",
        "05_streaming.ipynb": "05_streaming_batches.txt",
        "06_pipeline_production.ipynb": "06_pipeline_delta_outputs.txt",
    }
    for nb_name, out_name in mapping.items():
        nb_file = root / "notebooks" / nb_name
        if nb_file.exists():
            (out_dir / out_name).write_text(extract_notebook_outputs(nb_file), encoding="utf-8")

    # Arborescence MinIO
    res = subprocess.run(
        ["bash", str(root / "scripts" / "capture_proofs.sh")],
        capture_output=True,
        text=True,
        check=False,
    )
    (out_dir / "06_minio_tree.txt").write_text(res.stdout + "\n" + res.stderr, encoding="utf-8")
    print(f"[export_proofs] Preuves enregistrées dans {out_dir}")


if __name__ == "__main__":
    main()
