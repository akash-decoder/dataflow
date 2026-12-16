import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
report = json.loads((ROOT / "demo/results.json").read_text(encoding="utf-8"))
template = (ROOT / "demo/template.html").read_text(encoding="utf-8")
assert template.count("__DATAFLOW_REPORT__") == 1
payload = json.dumps(report).replace("<", "\\u003c")
(ROOT / "demo/index.html").write_text(template.replace("__DATAFLOW_REPORT__", payload), encoding="utf-8")
