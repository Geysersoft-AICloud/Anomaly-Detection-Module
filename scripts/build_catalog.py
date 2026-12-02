#!/usr/bin/env python3
"""
명세 md(AAE_이상징후_정의_및_데이터수집_명세.md)의 3절(운영 매뉴얼 76) · 4절(Taxonomy 12) · 5절(신규 후보 10) 표와
7.3절(Persistence 기본값) · 8절(협의 체크리스트)을 읽어 rules/anomaly-catalog.json 을 만든다.
구현 상태는 src/rca/catalog.py IMPLEMENTATION 을 병합한다.

  python3 scripts/build_catalog.py ../AAE_이상징후_정의_및_데이터수집_명세.md
  python3 scripts/build_catalog.py ../AAE_이상징후_정의_및_데이터수집_명세.md --check   # 파일을 쓰지 않고 차이만 보고
"""
import json
import os
import re
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src import config
from src.rca.catalog import IMPLEMENTATION, STATUSES

_ROW_SPLIT = re.compile(r"(?<!\\)\|")
_HEADING_RE = re.compile(r"^(#{2,3})\s+(.*)$")
_CATEGORY_RE = re.compile(r"^3\.\d+\s+(.+?)\s*\((\d+)건\)\s*$")


def _cells(line: str) -> list[str]:
    parts = _ROW_SPLIT.split(line.strip())
    if parts and parts[0].strip() == "":
        parts = parts[1:]
    if parts and parts[-1].strip() == "":
        parts = parts[:-1]
    return [p.strip().replace("\\|", "|").replace("**", "").replace("`", "") for p in parts]


def _is_separator(cells: list[str]) -> bool:
    return bool(cells) and all(re.fullmatch(r":?-{3,}:?", c) for c in cells)


def _severity(word: str) -> str:
    return {"critical": "critical", "warning": "warning", "info": "info"}.get(word.strip().lower(), word.strip().lower())


def parse_spec(text: str) -> dict:
    items: list[dict] = []
    persistence: list[dict] = []
    checklist: list[dict] = []
    section = None
    category = ""
    header_seen = False

    for raw in text.splitlines():
        line = raw.rstrip()
        heading = _HEADING_RE.match(line)
        if heading:
            title = heading.group(2).strip()
            level = len(heading.group(1))
            header_seen = False
            if level == 2:
                if title.startswith("3."):
                    section, category = "manual", ""
                elif title.startswith("4."):
                    section, category = "taxonomy", "Anomaly Taxonomy"
                elif title.startswith("5."):
                    section, category = "candidate", "신규 후보"
                elif title.startswith("8."):
                    section = "checklist"
                else:
                    section = None
            else:
                cat = _CATEGORY_RE.match(title)
                if section == "manual" and cat:
                    category = cat.group(1).strip()
                elif title.startswith("7.3"):
                    section = "persistence"
                elif section in ("persistence",):
                    section = None
            continue
        if not line.startswith("|") or section is None:
            continue
        cells = _cells(line)
        if _is_separator(cells):
            continue
        if not header_seen:
            header_seen = True
            continue

        if section == "manual" and len(cells) >= 12 and cells[0].startswith("#"):
            items.append({
                "id": cells[0],
                "group": "manual",
                "category": category,
                "name": cells[1],
                "type": cells[2],
                "severity": _severity(cells[3]),
                "timing": cells[4],
                "judgement": cells[5],
                "primary_metrics": cells[6],
                "auxiliary_path": cells[7],
                "auxiliary_signals": cells[8],
                "recovery_auxiliary": cells[9],
                "recovery_negotiated": cells[10],
                "note": cells[11],
            })
        elif section == "taxonomy" and len(cells) >= 8 and cells[0].startswith("ANOM-"):
            items.append({
                "id": cells[0],
                "group": "taxonomy",
                "category": category,
                "name": cells[1],
                "definition_level": cells[2],
                "entity": cells[3],
                "signals": cells[4],
                "judgement": cells[5],
                "constraints": cells[6],
                "grade": cells[7],
            })
        elif section == "candidate" and len(cells) >= 7 and cells[0].startswith("ANOM-"):
            items.append({
                "id": cells[0],
                "group": "candidate",
                "category": category,
                "name": cells[1],
                "axis": cells[2],
                "sources": cells[3],
                "judgement": cells[4],
                "priority": cells[5],
                "prerequisite": cells[6],
            })
        elif section == "persistence" and len(cells) >= 4:
            persistence.append({
                "source": cells[0], "cadence": cells[1], "samples": cells[2], "duration": cells[3],
            })
        elif section == "checklist" and len(cells) >= 6 and cells[0].isdigit():
            checklist.append({
                "no": int(cells[0]), "kind": cells[1], "request": cells[2], "target": cells[3],
                "effect": cells[4], "status": "open" if "☐" in cells[5] else cells[5],
            })

    return {"items": items, "persistence_defaults": persistence, "negotiation_checklist": checklist}


def merge_implementation(parsed: dict) -> tuple[dict, list[str]]:
    warnings: list[str] = []
    ids = {item["id"] for item in parsed["items"]}
    for item in parsed["items"]:
        imp = IMPLEMENTATION.get(item["id"])
        if imp is None:
            warnings.append(f"no implementation entry for {item['id']} ({item.get('name')}) → planned")
            imp = {"status": "planned", "rule_ids": [], "components": [], "source_paths": [], "note": ""}
        if imp["status"] not in STATUSES:
            warnings.append(f"invalid status {imp['status']} for {item['id']}")
        item["implementation"] = imp
    for extra in sorted(set(IMPLEMENTATION) - ids):
        warnings.append(f"implementation entry {extra} has no spec item")
    return parsed, warnings


def build(spec_path: str) -> tuple[dict, list[str]]:
    with open(spec_path, encoding="utf-8") as fp:
        text = fp.read()
    version = re.search(r"\|\s*작성\s*\|\s*(.+?)\s*\|", text)
    parsed, warnings = merge_implementation(parse_spec(text))
    catalog = {
        "schema_version": "aae.anomaly-catalog.v1",
        "source": os.path.basename(spec_path),
        "source_version": version.group(1).strip() if version else "",
        "generated_by": "scripts/build_catalog.py",
        "status_legend": {
            "implemented": "현재 원천으로 규칙 동작",
            "partial": "보조 경로 일부만 (원 정의 metric 미수신)",
            "planned": "원천 미확보, 협의 또는 Prometheus 연동 후",
            "data": "AI 항목·임계치 미정, 메트릭 적재만 (2차년도 M1)",
            "blocked": "대체 경로 없음",
        },
        "counts": {
            "manual": sum(1 for i in parsed["items"] if i["group"] == "manual"),
            "taxonomy": sum(1 for i in parsed["items"] if i["group"] == "taxonomy"),
            "candidate": sum(1 for i in parsed["items"] if i["group"] == "candidate"),
        },
        **parsed,
    }
    return catalog, warnings


def main(argv: list[str]) -> int:
    args = [a for a in argv if not a.startswith("--")]
    check_only = "--check" in argv
    if not args:
        print(__doc__)
        return 2
    catalog, warnings = build(args[0])
    for w in warnings:
        print("warning:", w, file=sys.stderr)
    counts = catalog["counts"]
    if counts["manual"] != 76 or counts["taxonomy"] != 12 or counts["candidate"] != 10:
        print(f"error: parsed counts {counts} != expected manual=76 taxonomy=12 candidate=10", file=sys.stderr)
        return 1
    rendered = json.dumps(catalog, ensure_ascii=False, indent=1) + "\n"
    out_path = config.RULE_CATALOG_PATH
    if check_only:
        try:
            with open(out_path, encoding="utf-8") as fp:
                same = fp.read() == rendered
        except OSError:
            same = False
        print("up-to-date" if same else "differs", out_path)
        return 0 if same else 1
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w", encoding="utf-8", newline="\n") as fp:
        fp.write(rendered)
    by_status: dict[str, int] = {}
    for item in catalog["items"]:
        by_status[item["implementation"]["status"]] = by_status.get(item["implementation"]["status"], 0) + 1
    print(f"wrote {out_path}: items={len(catalog['items'])} {counts} status={by_status} "
          f"persistence={len(catalog['persistence_defaults'])} checklist={len(catalog['negotiation_checklist'])}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
