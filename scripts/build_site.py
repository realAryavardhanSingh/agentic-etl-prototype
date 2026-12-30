"""Builds the website: python scripts/build_site.py --out dist

Copies site/, puts the numbers of results/benchmark.json into the page, and adds the Python
package and Pyodide's files, so that the finished folder needs no other host.
"""

import argparse
import html
import json
import re
import shutil
import zipfile
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from agentic_etl.bench import VISIBLE
from agentic_etl.hard_faults import HARD, every_fault
from agentic_etl.look_alikes import remembered
from agentic_etl.report import LABELS, losing_results, percent
from agentic_etl.web_api import handle

ROOT = Path(__file__).resolve().parent.parent
PYODIDE = (
    "pyodide.mjs",
    "pyodide.asm.mjs",
    "pyodide.asm.wasm",
    "python_stdlib.zip",
    "pyodide-lock.json",
)
GAINS = [step / 50 for step in range(1, 41)]
LONG_AGO = (2026, 1, 1, 0, 0, 0)


def page_values(data: dict[str, Any]) -> dict[str, str]:
    """What the {{names}} in index.html stand for."""
    p = data["params"]
    checked = data["adversary"] + data["settings_grid"]
    over = max(r["trials_over_budget"] for r in data["adversary"])
    grid = max(r["trials_over_budget"] for r in data["settings_grid"])
    losing = "\n".join(f"<li>{html.escape(line)}</li>" for line in losing_results(data))
    return {
        "budget": str(p["b"]),
        "planned": str(p["b_inner"]),
        "reserve": str(p["b"] - p["b_inner"]),
        "rows": str(p["n"]),
        "audits": str(p["m"]),
        "delay": str(p["d"]),
        "batches": str(p["horizon"]),
        "candidates": str(p["candidates"]),
        "good_enough": percent(p["theta_ok"], 0),
        "incidents": f"{data['mixed'][0]['incidents']:,}",
        "worst_share": percent(over, 2),
        "worst_share_settings": percent(grid, 2),
        "settings": str(len(data["settings_grid"])),
        "trials_checked": f"{sum(r['trials'] for r in checked):,}",
        "promise": f"{200 * p['alpha']:.0f}",
        "ring_delay": "3",
        "losing": losing,
        "easy_faults": menu(sorted(VISIBLE, key=lambda name: name != "cents")),
        "hard_faults": menu(HARD),
        "policies": "\n".join(
            f'<option value="{name}"{" selected" * (name == "copy_test")}>{label}</option>'
            for name, label in LABELS.items()
            if name != "harm_budget"
        ),
    }


def menu(names: Iterable[str]) -> str:
    lines = []
    for name in names:
        fault = every_fault(name)
        memory = [kind for kind in ("same", "look_alike") if has_memory(name, kind)]
        lines.append(
            f'<option value="{name}" data-story="{html.escape(fault.story)}" '
            f'data-memory="{" ".join(memory)}">{html.escape(fault.title)}</option>'
        )
    return "\n".join(lines)


def has_memory(fault: str, kind: str) -> bool:
    try:
        return remembered(fault, kind) is not None
    except ValueError:
        return False


def fill(page: str, values: dict[str, str]) -> str:
    return re.sub(r"\{\{(\w+)\}\}", lambda found: values[found[1]], page)


def zip_package(target: Path) -> None:
    files = [*(ROOT / "src" / "agentic_etl").rglob("*.py"), *(ROOT / "recordings").rglob("*.json")]
    with zipfile.ZipFile(target, "w") as bundle:
        for path in sorted(files):
            entry = zipfile.ZipInfo(path.relative_to(ROOT).as_posix(), LONG_AGO)
            bundle.writestr(entry, path.read_bytes(), zipfile.ZIP_DEFLATED)


def build(out: Path) -> None:
    if out.exists():
        if not (out / "engine").is_dir():
            raise SystemExit(
                f"{out} exists and doesn't look like an earlier build. Not touching it."
            )
        shutil.rmtree(out)
    shutil.copytree(ROOT / "site", out)
    results = json.loads((ROOT / "results" / "benchmark.json").read_text(encoding="utf-8"))
    page = (out / "index.html").read_text(encoding="utf-8")
    (out / "index.html").write_text(fill(page, page_values(results)), encoding="utf-8")

    (out / "results").mkdir()
    shutil.copy(ROOT / "results" / "benchmark.json", out / "results")
    asked = {f"{g:.2f}": json.dumps({"op": "ring", "gain": g, "d": 3}) for g in GAINS}
    rings = {name: json.loads(handle(request)) for name, request in asked.items()}
    (out / "results" / "ring.json").write_text(json.dumps(rings), encoding="utf-8")

    engine = out / "engine"
    engine.mkdir()
    zip_package(engine / "package.zip")
    for name in PYODIDE:
        shutil.copy(ROOT / "node_modules" / "pyodide" / name, engine)
    print(f"built {out}")


if __name__ == "__main__":
    options = argparse.ArgumentParser(description=__doc__)
    options.add_argument("--out", type=Path, default=ROOT / "dist")
    build(options.parse_args().out.resolve())
