"""Builds a small FDA-style landing folder with invented reports. Used by the tests and by CI."""
import hashlib
import json
import random
import sys
import zipfile
from pathlib import Path

HEAD = {
    "DEMO": "primaryid$caseid$caseversion$i_f_code$event_dt$mfr_dt$init_fda_dt$fda_dt$rept_cod$auth_num$mfr_num$mfr_sndr$"
            "lit_ref$age$age_cod$age_grp$sex$e_sub$wt$wt_cod$rept_dt$to_mfr$occp_cod$reporter_country$occr_country",
    "DRUG": "primaryid$caseid$drug_seq$role_cod$drugname$prod_ai",
    "REAC": "primaryid$caseid$pt$drug_rec_act",
    "OUTC": "primaryid$caseid$outc_cod",
    "INDI": "primaryid$caseid$indi_drug_seq$indi_pt",
}


def report(case, version=1, received="20260115", event="20260101", age="50", unit="YR", sex="F", country="US",
           drugs=(("PS", "ASPIRIN", "ASPIRIN"),), reactions=("Nausea",), outcomes=(), indications=(), first="20260110"):
    return dict(case=case, version=version, received=received, event=event, age=age, unit=unit, sex=sex,
                country=country, drugs=drugs, reactions=reactions, outcomes=outcomes, indications=indications, first=first)


def write_quarter(landing: Path, quarter: str, reports: list[dict], deleted=()) -> None:
    rows = {t: [h] for t, h in HEAD.items()}
    for r in reports:
        pid, c = f"{r['case']}{r['version']}", r["case"]
        rows["DEMO"].append(f"{pid}${c}${r['version']}$F${r['event']}$${r['first']}${r['received']}$EXP$$$$$"
                            f"{r['age']}${r['unit']}$${r['sex']}$Y$$$$$MD$US${r['country']}")
        rows["DRUG"] += [f"{pid}${c}${i}${role}${name}${ai}" for i, (role, name, ai) in enumerate(r["drugs"], 1)]
        rows["REAC"] += [f"{pid}${c}${pt}$" for pt in r["reactions"]]
        rows["OUTC"] += [f"{pid}${c}${o}" for o in r["outcomes"]]
        rows["INDI"] += [f"{pid}${c}${i}${pt}" for i, pt in r["indications"]]
    landing.mkdir(parents=True, exist_ok=True)
    path, yy = landing / f"{quarter}.zip", quarter[2:]
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for t, lines in rows.items():
            z.writestr(f"ASCII/{t}{yy}.txt", "\r\n".join(lines) + "\r\n")
        z.writestr(f"Deleted/DELETE{yy}.txt", "\r\n".join([" ", *map(str, deleted)]) + "\r\n")
    m = landing / "manifest.json"
    manifest = json.loads(m.read_text()) if m.exists() else {}
    data = path.read_bytes()
    manifest[quarter] = {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest(), "url": "invented"}
    m.write_text(json.dumps(manifest))


def ci_sample(landing: Path) -> None:
    """600 invented cases over two quarters in which WARFARIN and raised INR go together."""
    rng = random.Random(1)
    names = {"WARFARIN SODIUM": "WARFARIN SODIUM", "METFORMIN": "METFORMIN HYDROCHLORIDE", "LISINOPRIL": "LISINOPRIL"}
    for qi, (quarter, month) in enumerate([("2026Q1", "02"), ("2026Q2", "05")]):
        out = []
        for i in range(300):
            drug = rng.choice(list(names))
            inr = rng.random() < (0.5 if drug.startswith("WARF") else 0.03)
            out.append(report(1000 + qi * 1000 + i, received=f"2026{month}20", first=f"2026{month}10",
                              event=f"2026{month}{rng.randint(1, 9):02d}", age=str(rng.randint(20, 90)), sex=rng.choice("FM"),
                              drugs=(("PS", drug, names[drug] if rng.random() > 0.05 else ""),),
                              reactions=("International normalised ratio increased",) if inr else (rng.choice(["Nausea", "Headache", "Rash"]),),
                              outcomes=("HO",) if rng.random() < 0.3 else (), indications=((1, "Product used for unknown indication"),)))
        write_quarter(landing, quarter, out, deleted=[1005] if qi else [])


if __name__ == "__main__":
    ci_sample(Path(sys.argv[1]))
