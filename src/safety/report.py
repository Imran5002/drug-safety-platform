"""Read the analytics tables and write the README charts, docs/results.md and the dashboard data."""
import csv
import json
from contextlib import closing
from decimal import Decimal

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import psycopg2

from .config import REFERENCE, ROOT, pg

DOCS = ROOT / "docs"
INK, MUTED, GRID, BLUE, ORANGE, GRAY = "#191919", "#666666", "#e6e6e6", "#257de0", "#f47230", "#b5b5b5"
plt.rcParams.update({
    "font.size": 10, "text.color": INK, "axes.labelcolor": MUTED, "axes.edgecolor": GRID, "xtick.color": MUTED,
    "ytick.color": INK, "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False,
    "xtick.major.size": 0, "ytick.major.size": 0, "xtick.minor.size": 0, "axes.axisbelow": True,
    "legend.frameon": False, "savefig.dpi": 150, "savefig.bbox": "tight",
})
DRUGS_SHOWN, SIGNALS_SHOWN = 300, 12
QUERIES = {
    "funnel": "select name, cases from analytics.data_funnel order by step",
    "names": "select * from analytics.drug_name_quality order by report_rows desc",
    "validation": "select * from analytics.signal_validation order by is_known_effect desc, ror desc nulls last",
    "emerging": "select * from analytics.emerging_signals order by recent_ror_low / earlier_ror_high desc limit 25",
    "totals": """select count(*) as pairs, count(*) filter (where is_disproportionate) as disproportionate,
                 count(*) filter (where is_signal) as signals,
                 count(*) filter (where is_disproportionate and is_treated_condition) as treated_condition,
                 count(*) filter (where is_disproportionate and not is_clinical) as not_clinical,
                 count(distinct ingredient) as ingredients from analytics.safety_signals""",
    "drugs": f"""select i.ingredient, i.cases, sum(s.is_signal::int) as signals from core.dim_ingredient i
                 join analytics.safety_signals s using (ingredient) group by 1, 2 order by 2 desc limit {DRUGS_SHOWN}""",
    "top": f"""with d as (select ingredient from core.dim_ingredient order by cases desc limit {DRUGS_SHOWN}),
                 r as (select s.*, row_number() over (partition by ingredient order by ic_low desc) as n
                       from analytics.safety_signals s join d using (ingredient) where is_signal and s.cases >= 10)
               select ingredient, reaction, cases, serious_cases, ror, ror_low, ror_high from r where n <= {SIGNALS_SHOWN}
               order by ingredient, n""",
    "quarters": f"""with d as (select ingredient from core.dim_ingredient order by cases desc limit {DRUGS_SHOWN})
                    select ingredient, report_quarter as quarter, cases from staging.stg_ingredient_counts
                    join d using (ingredient) where report_quarter >= '2023Q1' order by 1, 2""",
}


def fetch() -> dict[str, pd.DataFrame]:
    out = {}
    with closing(psycopg2.connect(**pg())) as conn, conn.cursor() as cur:
        for name, sql in QUERIES.items():
            cur.execute(sql)
            df = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
            out[name] = df.apply(lambda s: s.astype(float) if s.map(type).eq(Decimal).any() else s)
    return out


def title(fig, head, sub):
    h = fig.get_figheight()
    fig.text(0.01, 1 + 0.35 / h, head, fontsize=14, fontweight="bold", va="top")
    fig.text(0.01, 1 + 0.05 / h, sub, fontsize=10, color=MUTED, va="top")


def auc(v: pd.DataFrame) -> float:
    """Chance that a known effect ranks above an unrelated pair. Unseen pairs rank lowest."""
    s = v.ic_low.fillna(-99).to_numpy(float)
    known, other = s[v.is_known_effect], s[~v.is_known_effect]
    diff = known[:, None] - other[None, :]
    return float(((diff > 0) + 0.5 * (diff == 0)).mean())


def validation_chart(v: pd.DataFrame) -> None:
    rng = np.random.default_rng(1)
    fig, ax = plt.subplots(figsize=(9, 3.2))
    for y, known, name in [(1, True, "Known side effects"), (0, False, "Unrelated pairs")]:
        g = v[v.is_known_effect == known]
        seen = g[g.ror.notna()]
        for flagged, color in [(True, BLUE), (False, GRAY)]:
            p = seen[seen.is_flagged == flagged]
            ax.scatter(p.ror, y + rng.uniform(-0.2, 0.2, len(p)), s=52, color=color, ec="white", lw=1, zorder=3)
        ax.text(0.0005, y + 0.12, name, fontweight="bold", va="center")
        ax.text(0.0005, y - 0.12, f"{int(g.is_flagged.sum())} of {len(g)} flagged", color=MUTED, va="center")
    ax.axvline(1, color=MUTED, lw=1, ls=(0, (4, 3)))
    ax.set_xscale("log")
    ax.set_xlim(0.0004, 1500)
    ax.set_xticks([0.01, 0.1, 1, 10, 100, 1000], ["0.01", "0.1", "1", "10", "100", "1,000"])
    ax.set_ylim(-0.5, 1.5)
    ax.yaxis.set_visible(False)
    ax.set_xlabel("Reporting odds ratio (1 = reported as often as with other drugs)")
    title(fig, "The method finds known side effects and leaves unrelated pairs alone",
          "Each dot is one drug and reaction from a list fixed before the analysis. Blue = flagged.\n"
          f"{int(v.ror.isna().sum())} unrelated pairs were seen in fewer than three cases and have no dot.")
    fig.savefig(DOCS / "validation.png")
    plt.close(fig)


def forest_chart(top: pd.DataFrame, drug: str) -> None:
    t = top[top.ingredient == drug].head(10).iloc[::-1]
    fig, ax = plt.subplots(figsize=(9, 4.2))
    y = np.arange(len(t))
    ax.hlines(y, t.ror_low, t.ror_high, color=BLUE, lw=5, alpha=0.3)
    ax.plot(t.ror, y, "o", color=BLUE, ms=8, mec="white")
    for i, r in zip(y, t.itertuples()):
        ax.text(r.ror_high * 1.12, i, f"{r.ror:.1f}  ({r.cases:,} cases)", va="center", fontsize=9)
    ax.set_yticks(y, t.reaction)
    ax.set_xscale("log")
    ax.set_xlim(0.8, t.ror_high.max() * 6)
    ax.axvline(1, color=MUTED, lw=1, ls=(0, (4, 3)))
    ax.set_xticks([1, 10, 100], ["1", "10", "100"])
    ax.set_xlabel("Reporting odds ratio with 95% interval")
    title(fig, f"Strongest reporting signals for {drug}",
          "Reported more often than with other drugs. This is not proof of cause and not a measure of risk.")
    fig.savefig(DOCS / "example_signals.png")
    plt.close(fig)


def markdown(df: pd.DataFrame) -> str:
    def show(v):
        return f"{v:,.1f}" if isinstance(v, float) else f"{v:,}" if isinstance(v, int | np.integer) and not isinstance(v, bool) else str(v)
    rows = [df.columns, ["---"] * len(df.columns), *[[show(v) for v in r] for r in df.itertuples(index=False)]]
    return "\n".join("| " + " | ".join(map(str, r)) + " |" for r in rows)


def results(d: dict, accuracy: pd.DataFrame) -> None:
    v = d["validation"]
    known, other = v[v.is_known_effect], v[~v.is_known_effect]
    names = d["names"].assign(share=lambda x: 100 * x.share_of_rows)[["method", "spellings", "report_rows", "share"]]
    cols = {"ingredient": "drug", "ror": "ROR", "ror_low": "low", "ror_high": "high"}
    detail = v.assign(flagged=v.is_flagged.map({True: "yes", False: "no"}))[
        ["is_known_effect", "ingredient", "reaction", "cases", "ror", "ror_low", "ror_high", "flagged"]].rename(columns=cols)
    show = [c for c in detail if c != "is_known_effect"]
    text = f"""# Results

Generated by `python -m safety report`. Do not edit by hand.

These are reporting patterns in the FDA's public data. They do not show that a drug causes a reaction or
how often it happens. Nobody should start, stop or change a medicine because of this page.

## From reports to cases

{markdown(d["funnel"].replace("_", " ", regex=True))}

## Signals

{markdown(d["totals"].T.reset_index().set_axis(["measure", "count"], axis=1).replace("_", " ", regex=True))}

## Validation

- Known side effects flagged: {int(known.is_flagged.sum())} of {len(known)} ({known.is_flagged.mean():.0%})
- Unrelated pairs flagged: {int(other.is_flagged.sum())} of {len(other)} ({other.is_flagged.mean():.0%})
- Pairs seen in fewer than three cases, counted as not flagged: {int(v.ror.isna().sum())}
- AUC: {auc(v):.3f} (0.5 = guessing, 1 = perfect)

## Drug names

{markdown(names)}

Accuracy on names with a known answer, with that answer hidden:

{markdown(accuracy)}

## Reporting that rose most in the last four quarters

News coverage, new uses and new products cause rises too. Each row is a question, not an answer.

{markdown(d["emerging"][["ingredient", "reaction", "recent_cases", "earlier_cases", "recent_ror", "earlier_ror"]].rename(columns=cols))}

## Every known side effect tested

{markdown(detail[detail.is_known_effect][show])}

## Every unrelated pair tested

{markdown(detail[~detail.is_known_effect][show])}
"""
    (DOCS / "results.md").write_text(text.replace("nan", "-"))


def dashboard(d: dict) -> None:
    quarters = sorted(d["quarters"].quarter.unique())
    by_q = {k: dict(zip(g.quarter, g.cases)) for k, g in d["quarters"].groupby("ingredient")}
    tops = {k: [[r.reaction, int(r.cases), round(r.ror, 2), round(r.ror_low, 2), round(r.ror_high, 2)] for r in g.itertuples()]
            for k, g in d["top"].groupby("ingredient")}
    drugs = [{"name": r.ingredient, "cases": int(r.cases), "signals": int(r.signals),
              "quarters": [int(by_q.get(r.ingredient, {}).get(q, 0)) for q in quarters], "top": tops.get(r.ingredient, [])}
             for r in d["drugs"].itertuples()]
    v = d["validation"]
    k, o = v[v.is_known_effect], v[~v.is_known_effect]
    payload = {"quarters": quarters, "drugs": drugs, "counted": int(d["funnel"].set_index("name").cases["counted"]),
               "validation": {"known": [int(k.is_flagged.sum()), len(k)], "unrelated": [int(o.is_flagged.sum()), len(o)]}}
    (DOCS / "data.js").write_text("window.SAFETY = " + json.dumps(payload, separators=(",", ":")) + ";\n")


def run() -> None:
    DOCS.mkdir(exist_ok=True)
    d = fetch()
    path = REFERENCE / "name_matching_accuracy.csv"
    accuracy = pd.read_csv(path, quoting=csv.QUOTE_MINIMAL) if path.exists() else pd.DataFrame({"method": ["not measured"]})
    validation_chart(d["validation"])
    example = "apixaban" if "apixaban" in set(d["top"].ingredient) else d["top"].ingredient.iloc[0]
    forest_chart(d["top"], example)
    results(d, accuracy)
    dashboard(d)
