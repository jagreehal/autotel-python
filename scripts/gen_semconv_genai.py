"""Generate src/autotel/semconv_genai.py from the OTel GenAI semantic conventions model.

Pass a checkout of the conventions. ``--check`` compares the generated file with it.

    uv run --with pyyaml python scripts/gen_semconv_genai.py ~/src/semantic-conventions-genai
    uv run --with pyyaml python scripts/gen_semconv_genai.py ~/src/semantic-conventions-genai --check
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path
from typing import TypeAlias, TypedDict

import yaml
from typing_extensions import NotRequired

OUT = Path(__file__).resolve().parent.parent / "src/autotel/semconv_genai.py"
ENUMS = (
    "gen_ai.operation.name",
    "gen_ai.provider.name",
    "gen_ai.token.modality",
    "mcp.method.name",
)


Yaml: TypeAlias = "str | int | float | bool | list[Yaml] | dict[str, Yaml] | None"


class Member(TypedDict):
    value: str


class EnumType(TypedDict):
    members: list[Member]


class Attribute(TypedDict):
    key: str
    type: NotRequired[str | EnumType]
    deprecated: NotRequired[Yaml]


class Metric(TypedDict):
    name: str
    instrument: str
    unit: str
    annotations: NotRequired[dict[str, dict[str, list[float]]] | None]


def _const(key: str) -> str:
    return re.sub(r"[^A-Za-z0-9]", "_", key).upper()


def _walk_refs(node: Yaml, found: set[str]) -> None:
    if isinstance(node, dict):
        if isinstance(node.get("ref"), str):
            found.add(node["ref"])
        for value in node.values():
            _walk_refs(value, found)
    elif isinstance(node, list):
        for value in node:
            _walk_refs(value, found)


def render(repo: Path) -> str:
    attributes: dict[str, Attribute] = {}
    refs: set[str] = set()
    metrics: dict[str, Metric] = {}
    events: set[str] = set()
    for path in sorted(repo.glob("model/*/*.yaml")):
        doc = yaml.safe_load(path.read_text())
        for attribute in doc.get("attributes", []):
            attributes[attribute["key"]] = attribute
        for metric in doc.get("metrics", []):
            metrics[metric["name"]] = metric
        for event in doc.get("events", []):
            events.add(event["name"])
        _walk_refs(doc, refs)

    version = subprocess.run(
        ["git", "-C", str(repo), "describe", "--tags", "--always"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()

    lines = [
        '"""OTel GenAI and MCP semantic convention names. Generated: do not edit.',
        "",
        f"Source: open-telemetry/semantic-conventions-genai {version}",
        "Regenerate with scripts/gen_semconv_genai.py.",
        '"""',
        "",
        "from typing import Final",
        "",
        f'SEMCONV_GENAI_VERSION: Final = "{version}"',
        "",
        "# Attributes the GenAI model defines, and the ones it uses from the core conventions.",
    ]
    lines += _attribute_lines(attributes, (set(attributes) | refs) - set(metrics) - events)
    lines += ["", "# Metrics: name, then (instrument, unit, explicit bucket boundaries)."]
    lines += _metric_lines(metrics)
    lines += ["", "# Events."]
    lines += [f'{_const(name)}_EVENT: Final = "{name}"' for name in sorted(events)]
    text = "\n".join(lines) + "\n"
    return subprocess.run(
        ["ruff", "format", "--stdin-filename", str(OUT), "-"],
        input=text,
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def _attribute_lines(attributes: dict[str, Attribute], keys: set[str]) -> list[str]:
    lines = []
    for key in sorted(keys):
        deprecated = " # deprecated" if attributes.get(key, {}).get("deprecated") else ""
        lines.append(f'{_const(key)}: Final = "{key}"{deprecated}')

    lines += ["", "# Well-known values."]
    for key in ENUMS:
        members = attributes[key]["type"]["members"]
        values = ", ".join(sorted(f'"{member["value"]}"' for member in members))
        lines.append(f"{_const(key)}_VALUES: Final = frozenset({{{values}}})")
    return lines


def _metric_lines(metrics: dict[str, Metric]) -> list[str]:
    lines = []
    for name in sorted(metrics):
        lines.append(f'{_const(name)}: Final = "{name}"')
    lines.append("METRICS: Final[dict[str, tuple[str, str, list[float] | None]]] = {")
    for name in sorted(metrics):
        metric = metrics[name]
        buckets = (
            (metric.get("annotations") or {})
            .get("code_generation", {})
            .get("explicit_bucket_boundaries")
        )
        lines.append(f'    "{name}": ("{metric["instrument"]}", "{metric["unit"]}", {buckets}),')
    lines.append("}")
    return lines


def main() -> int:
    repo = Path(sys.argv[1]).expanduser()
    text = render(repo)
    if "--check" in sys.argv:
        if OUT.read_text() != text:
            print(f"{OUT} is out of date with {repo}", file=sys.stderr)
            return 1
        return 0
    OUT.write_text(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
