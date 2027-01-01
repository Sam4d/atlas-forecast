"""Generate a self-contained HTML report from the current backtest."""

import csv
import json
from pathlib import Path

from atlas.batch import ROOT
from atlas.config import settings
from atlas.jobs.lake import source


def render(root):
    runs = list(root.glob("forecast-*/metrics.json"))
    if len(runs) != 1:
        raise ValueError("Select exactly one forecast version for reporting")
    run = runs[0]
    report = json.loads(run.read_text())
    recovery = json.loads((root / "recovery.json").read_text())
    if (
        report["snapshot"] != root.name
        or recovery["different_rows"]
        or not recovery["unchanged_forecast_files"]
    ):
        raise ValueError("Run forecast and verify recovery on the same snapshot first")
    with (run.parent / "zones.csv").open() as f:
        rows = list(csv.DictReader(f))
    html = Path("docs/template.html").read_text().replace("{{month}}", settings.month)
    cards, sections, folds = [], [], []
    for h, m in report["metrics"].items():
        a, b = m["seasonal"]["wape"], m["lightgbm"]["wape"]
        cards.append(f"""<article><h2>{h} minutes</h2><strong>{b:.2%}</strong> WAPE
            <div class="bar" style="width:{250 * b}%"></div>LightGBM
            <div class="bar base" style="width:{250 * a}%"></div>Weekly baseline · {a:.2%}
            <p>MAE &nbsp; {m["lightgbm"]["mae"]:.3f} vs {m["seasonal"]["mae"]:.3f}</p></article>""")
        first, second = m["folds"]
        folds.append(f"""<tr><td>{int(h)} min</td><td>{first[0]["wape"]:.2%} / {first[1]["wape"]:.2%}</td>
        <td>{second[0]["wape"]:.2%} / {second[1]["wape"]:.2%}</td></tr>""")
        items = []
        for row in rows:
            if row["minutes"] != h:
                continue
            base, model = float(row["seasonal_mae"]), float(row["lightgbm_mae"])
            items.append(f"""<tr><td>{int(row["zone"])}</td><td>{base:.3f}</td><td>{model:.3f}</td>
                <td class="{"win" if base > model else "loss"}">{base - model:+.3f}</td></tr>""")
        if len(items) != 263:
            raise ValueError("Incomplete zone table")
        sections.append(f"""<details {"open" if h == "15" else ""}><summary>{h}-minute forecasts</summary>
          <div class="scroll"><table><thead><tr><th>Zone</th><th>Weekly</th><th>LightGBM</th><th>MAE saved</th></tr></thead>
          <tbody>{"".join(items)}</tbody></table></div></details>""")
    result = html.replace("{{cards}}", "".join(cards)).replace(
        "{{zones}}", "".join(sections)
    )
    result = result.replace("{{total}}", f"{recovery['processed']:,}").replace(
        "{{late}}", f"{recovery['late']:,}"
    )
    result = result.replace("{{folds}}", "".join(folds))
    result = result.replace("{{hash}}", root.name.split("-")[0])
    (ROOT / "atlas.html").write_text(result)


if __name__ == "__main__":
    render(source()[1])
