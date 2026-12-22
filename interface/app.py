"""Interface web FastFood.ma : tableau de bord local, sans Docker ni bibliotheque a installer.

Usage (terminal VS Code, a la racine du projet) :
    python interface/app.py
    python interface/app.py --port 8600 --no-browser

Sources affichees :
  * Vue d'ensemble : recalculee ici en Python depuis data/orders_history.jsonl (memes regles que la Partie 2) ;
  * Temps reel     : simulation en memoire avec le generateur de producer/producer.py (ni Kafka ni Spark) ;
  * Fiabilite et Graphe : resultats des executions Spark enregistres dans outputs/.
"""
import argparse
import json
import socket
import subprocess
import sys
import threading
import time
import webbrowser
from collections import Counter, defaultdict, deque
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "producer"))
import producer as gen  # noqa: E402

HISTORY = ROOT / "data" / "orders_history.jsonl"
RESTAURANTS = ROOT / "data" / "restaurants.json"
OUT = ROOT / "outputs"
SERVICES = [("Kafka", 29092, None), ("Spark Master", 8090, "http://localhost:8090"),
            ("Spark UI", 4050, "http://localhost:4050"), ("Console MinIO", 9101, "http://localhost:9101"),
            ("JupyterLab", 8888, "http://localhost:8888")]


def read_jsonl(path):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def read_json(name):
    return json.loads((OUT / name).read_text(encoding="utf-8"))


# --------------------------------------------------------------------- batch
class History:
    def __init__(self):
        if not HISTORY.exists():     # fichier non versionne : on le regenere (graine fixe 2026)
            print("data/orders_history.jsonl absent : generation de 50 000 evenements...")
            subprocess.run([sys.executable, str(ROOT / "producer" / "producer.py"), "--mode", "file",
                            "--n", "50000", "--out", str(HISTORY)], check=True, cwd=ROOT)
        self.restaurants = {r["restaurant_id"]: r for r in read_jsonl(RESTAURANTS)}
        self.events = read_jsonl(HISTORY)
        for e in self.events:
            e["category"] = self.restaurants[e["restaurant_id"]]["category"]

    def summary(self, city="", category=""):
        ca_city, n_city, ca_cat, ca_day, n_rest = (defaultdict(float), Counter(), defaultdict(float),
                                                    defaultdict(float), Counter())
        status, total = Counter(), 0
        for e in self.events:
            if (city and e["city"] != city) or (category and e["category"] != category):
                continue
            total += 1
            status[e["status"]] += 1
            if e["status"] == "DELIVERED":
                amount = e["amount_mad"]
                ca_city[e["city"]] += amount
                n_city[e["city"]] += 1
                ca_cat[e["category"]] += amount
                ca_day[e["event_time"][:10]] += amount
                n_rest[e["restaurant_id"]] += 1
        ca, n = sum(ca_city.values()), sum(n_city.values())
        return {
            "evenements": total, "ca": round(ca, 2), "livrees": n, "panier": round(ca / n, 2) if n else 0,
            "annulation": round(100 * status["CANCELLED"] / status["CREATED"], 1) if status["CREATED"] else 0,
            "villes": [{"nom": c, "ca": round(v, 2), "livrees": n_city[c], "panier": round(v / n_city[c], 2)}
                       for c, v in sorted(ca_city.items(), key=lambda kv: -kv[1])],
            "categories": [{"nom": c, "ca": round(v, 2)} for c, v in sorted(ca_cat.items(), key=lambda kv: -kv[1])],
            "jours": [{"nom": d, "ca": round(v, 2)} for d, v in sorted(ca_day.items())],
            "restaurants": [{"id": r, "nom": self.restaurants[r]["name"], "ville": self.restaurants[r]["city"],
                             "categorie": self.restaurants[r]["category"], "livrees": k}
                            for r, k in n_rest.most_common(8)],
        }


# --------------------------------------------------------------------- temps reel (simulation)
class Live:
    """Rejoue en memoire les regles de la Partie 5 : dedoublonnage, watermark 10 min, fenetres de 10 min."""
    ACCEL = 30          # une fenetre de 10 minutes dure 20 secondes reelles
    WATERMARK = timedelta(minutes=10)

    def __init__(self):
        self.lock = threading.Lock()
        self.rate, self.running, self.last_poll = 20, False, 0.0
        self.reset()
        threading.Thread(target=self._loop, daemon=True).start()

    def reset(self):
        world = gen.World(int(time.time()))
        self.sim = gen.Simulator(world, lambda m: None)
        self.now = datetime.now(timezone.utc)
        self.wm = None
        self.max_event = None
        self.seen = set()
        self.windows = defaultdict(lambda: {"commandes": 0, "ca": 0.0})
        self.cities = {c: Counter() for c in gen.CITIES}
        self.ca_city = defaultdict(float)
        self.feed = deque(maxlen=14)
        self.count = Counter()

    def _loop(self):
        last = time.time()
        while True:
            time.sleep(1 / self.rate)
            t = time.time()
            elapsed, last = min(t - last, 0.5), t
            with self.lock:
                if self.running and t - self.last_poll > 30:   # plus aucune page ouverte
                    self.running = False
                if self.running:
                    self.now += timedelta(seconds=elapsed * self.ACCEL)
                    for ev in self.sim.next_event(self.now):
                        self._process(ev)

    def _process(self, ev):
        self.count["recus"] += 1
        et = datetime.strptime(ev["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        start = et.replace(minute=et.minute // 10 * 10, second=0)
        key = (ev["order_id"], ev["status"])
        if key in self.seen:
            verdict = "doublon"
        elif self.wm and start + timedelta(minutes=10) <= self.wm:
            verdict = "trop tard"
        else:
            verdict = "accepte"
        self.count[verdict] += 1
        self.feed.appendleft({"heure": et.strftime("%H:%M:%S"), "id": ev["order_id"], "ville": ev["city"],
                              "statut": ev["status"], "montant": ev["amount_mad"], "verdict": verdict})
        if verdict != "accepte":
            return
        self.seen.add(key)
        w = self.windows[start]
        self.cities[ev["city"]][ev["status"]] += 1
        if ev["status"] == "CREATED":
            w["commandes"] += 1
        elif ev["status"] == "DELIVERED":
            w["ca"] += ev["amount_mad"]
            self.ca_city[ev["city"]] += ev["amount_mad"]
        self.max_event = max(self.max_event or et, et)
        self.wm = self.max_event - self.WATERMARK

    def command(self, action, rate=None):
        with self.lock:
            self.last_poll = time.time()
            if rate in (5, 20, 50):
                self.rate = rate
            if action == "start":
                self.running = True
            elif action == "stop":
                self.running = False
            elif action == "reset":
                self.running = False
                self.reset()

    def state(self):
        with self.lock:
            self.last_poll = time.time()
            return {
                "actif": self.running, "debit": self.rate, "horloge": self.now.strftime("%H:%M:%S"),
                "watermark": self.wm.strftime("%H:%M:%S") if self.wm else None,
                "recus": self.count["recus"], "acceptes": self.count["accepte"],
                "doublons": self.count["doublon"], "tardifs": self.count["trop tard"],
                "ca": round(sum(self.ca_city.values()), 2),
                "fenetres": [{"nom": s.strftime("%H:%M"), "commandes": w["commandes"], "ca": round(w["ca"], 2),
                              "fermee": bool(self.wm and s + timedelta(minutes=10) <= self.wm)}
                             for s, w in sorted(self.windows.items())[-12:]],
                "villes": [{"nom": c, "creees": k["CREATED"], "livrees": k["DELIVERED"], "annulees": k["CANCELLED"],
                            "ca": round(self.ca_city[c], 2)} for c, k in self.cities.items()],
                "flux": list(self.feed),
            }


# --------------------------------------------------------------------- resultats Spark enregistres
def lag(name):
    """Somme de la colonne LAG d'une sortie de kafka-consumer-groups.sh."""
    text = (OUT / name).read_text(encoding="utf-8-sig")
    return sum(int(p[5]) for p in (line.split() for line in text.splitlines())
               if len(p) > 5 and p[0] == "fastfood-pipeline")


def reliability():
    v = read_json("part5_verify_apres_redemarrage.json")
    return {
        "retard": [{"nom": "Juste après l'arrêt", "valeur": lag("part5_consumer_group_avant.txt")},
                   {"nom": "Pendant l'arrêt", "valeur": lag("part5_consumer_group_pendant_arret.txt")},
                   {"nom": "Après la reprise", "valeur": lag("part5_consumer_group_apres.txt")}],
        "messages": v["kafka_total_messages"], "silver": v["silver_rows"], "doublons": v["silver_duplicates"],
        "gold": v["gold_rows"], "gold_villes": v["gold_by_city"], "sessions": v["courier_sessions_rows"],
        "historique": [{"version": h["version"], "date": h["timestamp"],
                        "lignes": json.loads(h["operationMetrics"].replace("'", '"')).get("numOutputRows", "0")
                        if isinstance(h["operationMetrics"], str) else h["operationMetrics"].get("numOutputRows", "0")}
                       for h in v["delta_history"]],
    }


def graph():
    g, c = read_json("part6_graphframes.json"), read_json("part6_compare.json")
    return {"sommets": g["nb_sommets"], "aretes": g["nb_aretes"], "types": g["sommets_par_type"],
            "composantes": c["composantes"]["nombre"], "ecarts": c["comparaison"]["ecarts_degree"],
            "compares": c["comparaison"]["sommets_communs"],
            "livreurs": [{"nom": r["label"], "ville": r["city"], "valeur": r["inDegree"]} for r in g["top_livreurs"]],
            "clients": [{"nom": r["label"], "ville": r["city"], "valeur": r["outDegree"]} for r in g["top_clients"]],
            "restaurants": [{"nom": r["label"], "ville": r["city"], "valeur": r["inDegree"]}
                            for r in g["top_restaurants"]],
            "villes": g["motifs_par_ville"]}


def services():
    res = []
    for name, port, url in SERVICES:
        with socket.socket() as s:
            s.settimeout(0.3)
            res.append({"nom": name, "port": port, "url": url, "actif": s.connect_ex(("127.0.0.1", port)) == 0})
    return res


# --------------------------------------------------------------------- serveur HTTP
class Handler(BaseHTTPRequestHandler):
    history = live = None

    def log_message(self, *args):
        pass

    def _local(self):      # refuse les requetes venues d'un autre site
        host = (self.headers.get("Host") or "").rsplit(":", 1)[0]
        origin = self.headers.get("Origin")
        return host in ("localhost", "127.0.0.1") and (not origin or urlparse(origin).netloc == self.headers["Host"])

    def _send(self, body, ctype="application/json; charset=utf-8", code=200):
        if not isinstance(body, bytes):
            body = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _handle(self, routes):
        if not self._local():
            return self._send({"erreur": "acces refuse"}, code=403)
        url = urlparse(self.path)
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        route = routes.get(url.path)
        if not route:
            return self._send({"erreur": "page inconnue"}, code=404)
        try:
            route(query)
        except (OSError, KeyError, ValueError) as exc:
            self._send({"erreur": f"{type(exc).__name__} : {exc}"}, code=500)

    def do_GET(self):
        self._handle({
            "/": lambda q: self._send((Path(__file__).parent / "index.html").read_bytes(), "text/html; charset=utf-8"),
            "/api/batch": lambda q: self._send(self.history.summary(q.get("ville", ""), q.get("categorie", ""))),
            "/api/live": lambda q: self._send(self.live.state()),
            "/api/fiabilite": lambda q: self._send(reliability()),
            "/api/graphe": lambda q: self._send(graph()),
            "/api/services": lambda q: self._send(services()),
        })

    def do_POST(self):
        def command(q):
            self.live.command(q.get("action"), int(q.get("debit", 0)))
            self._send(self.live.state())
        self._handle({"/api/live": command})


def main():
    ap = argparse.ArgumentParser(description="Interface web FastFood.ma")
    ap.add_argument("--port", type=int, default=8600)
    ap.add_argument("--no-browser", action="store_true", help="ne pas ouvrir le navigateur")
    args = ap.parse_args()
    Handler.history, Handler.live = History(), Live()
    try:
        server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    except OSError:
        sys.exit(f"Le port {args.port} est deja pris. Essayez : python interface/app.py --port {args.port + 1}")
    url = f"http://localhost:{args.port}"
    print(f"Interface FastFood.ma : {url}   (Ctrl+C pour arreter)", flush=True)
    if not args.no_browser:
        webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("Interface arretee.")


if __name__ == "__main__":
    main()
