"""Partie 5 - preuve de reprise : compare le dernier batch du run 1 et le premier batch du run 2
(requete Silver) a partir des journaux de progression, et verifie la continuite des offsets.

Usage (python simple, sans Spark) : python3 src/part5_restart_proof.py
"""
import json
import os

OUT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "outputs")


def silver_batches(tag):
    p = os.path.join(OUT, f"part5_progress_{tag}.jsonl")
    rows = [json.loads(l) for l in open(p) if l.strip()]
    return [r for r in rows if r["name"] == "p5_silver_orders_clean"]


runs = [t for t in ["run1", "run2", "run3_drain"] if os.path.exists(os.path.join(OUT, f"part5_progress_{t}.jsonl"))]
batches = {t: silver_batches(t) for t in runs}
lines, ok = [], True
for a, b in zip(runs, runs[1:]):
    last_a = [x for x in batches[a] if x["numInputRows"] > 0][-1]
    first_b = batches[b][0]
    end_a = json.loads(json.dumps(last_a["sources"][0]["endOffset"]))
    start_b = json.loads(json.dumps(first_b["sources"][0]["startOffset"]))
    same = end_a == start_b
    ok &= same
    lines += [f"{a:10s} dernier batch  id={last_a['batchId']:<4} endOffset   = {end_a}",
              f"{b:10s} premier batch id={first_b['batchId']:<4} startOffset = {start_b}  -> {'IDENTIQUES' if same else 'DIFFERENTS'}",
              f"{'':10s} rattrapage : {first_b['numInputRows']} lignes lues dans ce premier batch (accumulees pendant l'arret)", ""]

# continuite : chaque batch commence ou le precedent s'arrete, et la somme des lignes = offsets parcourus
allb = [x for t in runs for x in batches[t]]
gaps, total_rows = 0, 0
for p, n in zip(allb, allb[1:]):
    if p["sources"][0]["endOffset"] != n["sources"][0]["startOffset"]:
        gaps += 1
for x in allb:
    total_rows += x["numInputRows"]
first_start = allb[0]["sources"][0]["startOffset"]
last_end = allb[-1]["sources"][0]["endOffset"]
span = sum(v for v in last_end["orders"].values()) - (
    sum(v for v in first_start["orders"].values()) if isinstance(first_start, dict) else 0)
lines.append(f"batches Silver : {len(allb)}  trous entre batches consecutifs : {gaps}")
lines.append(f"lignes lues (somme numInputRows) = {total_rows} ; offsets parcourus = {span}")
res = {"runs": runs, "continuite_ok": ok and gaps == 0, "total_rows": total_rows, "offsets_span": span,
       "run1": f"{len(batches['run1'])} micro-batches Silver", "text": "\n".join(lines)}
json.dump(res, open(os.path.join(OUT, "part5_restart_proof.json"), "w"), indent=2)
print(res["text"])
