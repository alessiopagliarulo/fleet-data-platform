"""Print docs/metrics.md from metrics.yaml. Run: make docs."""

from fleet.semantic.model import load_model


def render() -> str:
    m = load_model()
    out = [
        "# Metric definitions",
        "",
        "Generated from `semantic/metrics.yaml` by `make docs`. Do not edit.",
        "",
    ]
    out += ["## Metrics", "", "| Metric | Meaning | Unit | Owner |", "|---|---|---|---|"]
    out += [f"| `{x.name}` | {x.description} | {x.unit} | {x.owner} |" for x in m.metrics]
    out += ["", "## Dimensions", "", "| Dimension | Meaning |", "|---|---|"]
    out += [f"| `{d.name}` | {d.description} |" for d in m.dimensions]
    out += ["", "## SQL", ""]
    for x in m.metrics:
        filters = " AND ".join(m.base_filters + x.filters)
        out += [f"### {x.name}", "", "```sql", f"{x.sql}", f"-- WHERE {filters}", "```", ""]
    return "\n".join(out)


if __name__ == "__main__":
    print(render())
