"""Command line: python -m safety ingest | clean | names | cases | publish | evaluate | report"""
import argparse
import logging


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(prog="safety", description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    i = sub.add_parser("ingest", help="download new FDA quarters")
    i.add_argument("--refresh-latest", action="store_true", help="download the newest quarter again")
    for name, text in [("clean", "FDA files to Delta tables"), ("names", "resolve drug names to ingredients"),
                       ("cases", "deduplicate and count"), ("publish", "Delta Lake to PostgreSQL"),
                       ("evaluate", "measure drug name accuracy"), ("report", "charts, results and dashboard data")]:
        sub.add_parser(name, help=text)
    a = ap.parse_args()

    if a.cmd == "ingest":
        from . import ingest
        ingest.run(refresh_latest=a.refresh_latest)
    elif a.cmd == "report":
        from . import report
        report.run()
    else:
        import importlib

        from .spark import session
        spark = session()
        try:
            importlib.import_module({"clean": ".clean", "names": ".drug_names"}.get(a.cmd, f".{a.cmd}"), "safety").run(spark)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
