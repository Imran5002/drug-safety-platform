# Drug Safety Platform

A data pipeline that turns the FDA's raw side effect reports into a tested warehouse of safety signals:
drug and reaction pairs that are reported together more often than expected.

It processes 77 million rows from 15 quarterly releases (2023 Q1 to 2026 Q3) with Spark, Delta Lake,
dbt, PostgreSQL and Airflow.

> **These are reports, not proven side effects.** Anyone can file one, and the drug may not be the cause.
> The data cannot show how common a reaction is. Nothing here is medical advice.

**Does it work?** Against a list of drug and reaction pairs fixed before the analysis, it flagged 48 of
48 well-known side effects and 2 of 51 unrelated pairs.

![Validation](docs/validation.png)

## Architecture

```mermaid
flowchart LR
    F[FDA quarterly files] -->|checksum, file contract| L[Landing]
    L -->|Spark| S[Delta Lake<br/>typed tables by quarter]
    S --> N[Drug names<br/>to ingredients]
    R[RxNorm] --> N
    N --> C[Latest version,<br/>no duplicates]
    C -->|swap in one transaction| P[(PostgreSQL)]
    P -->|dbt| W[Star schema, case history,<br/>signals]
    W --> D[Dashboard]
    A[Airflow, weekly check] -.runs.-> F
```

## The hard part is the data

| Problem in the raw files | What the pipeline does | Effect |
|---|---|---|
| A case is sent again each time it is updated | Counts only the latest version. All versions stay in an SCD type 2 table, so any past date can be reconstructed | 6.15M reports become 5.30M cases |
| Several companies report the same event | Finds cases with the same date, age, sex, country, drugs and reactions | 134,675 duplicates removed |
| The FDA withdraws cases | Applies the deletion lists, unless the case was sent again later | 27,571 removed |
| One drug has many spellings | Resolves names to one base ingredient | 97.7% of 27.9M drug rows |
| A few reports name dozens of suspect drugs | Leaves out reports with more than 10 suspects | See below |

### Under 1% of reports nearly ruined the results

Some reports list up to 199 suspect drugs. Every drug on them pairs with every reaction, so the 0.25% of
cases with more than 20 suspects produced 37.5% of all pairs. In the first run, the top results for the
blood thinner apixaban included a skin disease and mite allergy. After leaving out reports with more
than 10 suspects, they are mostly bleeding, which is its known main risk.

![Apixaban signals](docs/example_signals.png)

### Matching drug names

RxNorm, the US drug name standard, offers an approximate search. It looked convenient until it turned
Novalgin (metamizole) into acetaminophen. So I measured each option on 1,000 product names whose
ingredient the FDA had already supplied, hiding that answer:

| Method | Names answered | Answers correct |
|---|---|---|
| Learned from earlier quarters, then exact RxNorm match (**used**) | 92.8% | 99.5% |
| RxNorm approximate search | 72.2% | 84.8% |

Names that cannot be matched with confidence stay unresolved. A wrong drug is worse than a missing one.

## Finding signals

For each drug and reaction the warehouse calculates the reporting odds ratio (ROR) with a 95% interval,
the proportional reporting ratio (PRR) and the information component (IC). A pair is a signal when it has
at least 5 cases and the lower end of the ROR interval is above 1. Two kinds are then set aside:

- terms that are not reactions, such as "Device difficult to use"
- conditions the drug is taken for, such as migraine with a migraine drug

Rising signals are found by comparing the last four quarters with everything before. One of the largest
is meningioma with medroxyprogesterone: 10,937 cases in a year after 1,354 before. A rise like this can
come from publicity or legal claims as well as from the drug.

All numbers are in [docs/results.md](docs/results.md).

## Engineering

- **File contracts.** A file with a missing column or too few rows stops before it reaches the lake.
- **Idempotent.** Each quarter is one Delta partition replaced in a single commit. A reissued file is
  noticed by its SHA-256 and processed again.
- **No half-loaded warehouse.** New tables are written beside the live ones and swapped in one transaction.
- **Tested.** 21 Python tests run the real Spark jobs on invented reports. dbt adds 18 data tests and a
  unit test, including the statistics against an example worked by hand.
- **Stops early.** Airflow looks for a new release every Monday and skips the rest if there is none.

## Run it

Needs Docker with about 8 GB of memory and 15 GB of disk.

```bash
docker compose up -d --build
docker compose logs airflow        # shows the login for http://localhost:8080
```

Start the `drug_safety_quarterly` DAG. The first run downloads about 1 GB from the FDA.

Without Docker you need Python 3.12, Java 17 or 21 and PostgreSQL. With `PYTHONPATH=src`, run
`python -m safety` with `ingest`, `clean`, `names`, `cases` and `publish`, then `dbt build --profiles-dir .`
inside `dbt/`, then `python -m safety report`.

## Layout

```
src/safety/   ingest, contracts, clean, drug_names, cases, publish, evaluate, report
dbt/          staging, core (star schema, case history), analytics, tests, reference lists
dags/         Airflow DAG
reference/    saved RxNorm answers and measured name accuracy
tests/        Python tests and a generator for invented reports
docs/         results, charts, dashboard
```

## Limits

- Reports are voluntary. Publicity, lawsuits and new products change what gets reported.
- With 5 million cases, small differences pass the threshold: 279,771 pairs count as signals. Strength of
  evidence and medical judgement matter more than the flag.
- I chose the validation list from well-known label warnings. It is not a published benchmark. The
  unrelated pairs are easy: 31 of 51 were seen in fewer than three cases.
- The 10-suspect limit was added after seeing the first results. Before it, the check gave 48 of 48 and
  3 of 51.
- Duplicates are only found when every field matches, so some remain.

## Data

- FDA Adverse Event Monitoring System (AEMS, formerly FAERS), quarterly data extract. This project is not
  affiliated with or endorsed by the FDA.
- This product uses publicly available data from the U.S. National Library of Medicine (NLM), National
  Institutes of Health, Department of Health and Human Services; NLM is not responsible for the product
  and does not endorse or recommend this or any other product.
- Raw files are not stored here. Chart.js is included under the MIT licence, as is this code.
