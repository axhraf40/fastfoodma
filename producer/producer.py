#!/usr/bin/env python3
"""
FastFood.ma - generateur d'evenements de commandes.

Modes :
  --mode restaurants            : ecrit le referentiel data/restaurants.json (200 lignes, JSON Lines)
  --mode file  --n 50000        : ecrit un historique data/orders_history.jsonl (n evenements)
  --mode kafka --rate 20        : publie en continu dans le topic Kafka "orders"

Le generateur simule volontairement des cas reels :
  * ~5 % d'evenements en retard (1 a 15 minutes, livreur hors reseau) : l'evenement
    est publie plus tard mais garde son event_time d'origine ;
  * ~2 % de doublons (meme order_id et meme status, renvoye une seconde fois).

Cycle de vie d'une commande : CREATED -> PICKED_UP -> DELIVERED, ou CANCELLED
(avant ou apres la prise en charge).
"""
import argparse
import heapq
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

CITIES = {  # ville : (code livreur, nb restaurants, lat, lon, nb livreurs)
    "Casablanca": ("CAS", 80, 33.5731, -7.5898, 30),
    "Rabat": ("RAB", 45, 34.0209, -6.8416, 18),
    "Marrakech": ("MAR", 40, 31.6295, -7.9811, 16),
    "Tanger": ("TNG", 35, 35.7595, -5.8340, 14),
}
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "poulet", "healthy", "libanais"]
NAME_PARTS = ["Dar", "Chez", "Le", "Bab", "Palais", "Atlas", "Medina", "Corniche", "Oasis", "Riad"]
NAME_SUFFIX = ["Gourmand", "Express", "Royal", "Food", "Saveurs", "Grill", "House", "Corner", "Delice", "Kitchen"]
N_CUSTOMERS = 20000

LATE_RATE = 0.05
DUP_RATE = 0.02
CANCEL_RATE = 0.08


def iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# --------------------------------------------------------------------------- #
# Referentiel
# --------------------------------------------------------------------------- #
def build_restaurants(seed: int = 42):
    rnd = random.Random(seed)
    restaurants, idx = [], 1
    for city, (_, n, lat, lon, _) in CITIES.items():
        for _ in range(n):
            restaurants.append({
                "restaurant_id": f"R-{idx:03d}",
                "name": f"{rnd.choice(NAME_PARTS)} {rnd.choice(NAME_SUFFIX)} {idx}",
                "city": city,
                "category": rnd.choice(CATEGORIES),
                "latitude": round(lat + rnd.uniform(-0.06, 0.06), 6),
                "longitude": round(lon + rnd.uniform(-0.06, 0.06), 6),
            })
            idx += 1
    return restaurants


class World:
    """Etat partage : restaurants, clients, livreurs, avec popularites non uniformes."""

    def __init__(self, seed: int):
        self.rnd = random.Random(seed)
        self.restaurants = build_restaurants()
        self.by_city = {c: [r for r in self.restaurants if r["city"] == c] for c in CITIES}
        # popularite de type Zipf : quelques restaurants tres demandes
        self.rest_weights = {c: [1.0 / (i + 1) ** 0.8 for i in range(len(rs))] for c, rs in self.by_city.items()}
        city_names = list(CITIES)
        city_w = [CITIES[c][1] for c in city_names]
        self.customer_city = {f"C-{i:05d}": self.rnd.choices(city_names, city_w)[0] for i in range(1, N_CUSTOMERS + 1)}
        self.customers = list(self.customer_city)
        self.couriers = {c: [f"L-{code}-{i:02d}" for i in range(1, nb + 1)] for c, (code, _, _, _, nb) in CITIES.items()}
        # quelques "concentrations" a detecter en Partie 6 (client tres actif, livreur surcharge)
        self.hot_customer = "C-00777"
        self.customer_city[self.hot_customer] = "Casablanca"
        self.hot_courier = "L-MAR-03"
        self.order_seq = 0

    def pick_courier(self, city: str, t: datetime) -> str:
        """Livreur disponible a l'instant t : chaque livreur travaille par cycles de
        40 min (25 min en service, 15 min de pause), decales selon son numero."""
        if city == "Marrakech" and self.rnd.random() < 0.25:
            return self.hot_courier          # livreur anormalement sollicite
        minute = t.timestamp() / 60
        on_duty = [c for i, c in enumerate(self.couriers[city]) if (minute + i * 7) % 40 < 25]
        return self.rnd.choice(on_duty or self.couriers[city])

    def new_order(self, t: datetime):
        rnd = self.rnd
        self.order_seq += 1
        customer = self.hot_customer if rnd.random() < 0.004 else rnd.choice(self.customers)
        city = self.customer_city[customer]
        rest = rnd.choices(self.by_city[city], self.rest_weights[city])[0]
        items = rnd.choices([1, 2, 3, 4, 5, 6], [20, 30, 25, 13, 8, 4])[0]
        amount = round(items * rnd.uniform(28, 75) + rnd.choice([0, 9, 15]), 2)
        distance = round(min(max(rnd.lognormvariate(1.15, 0.55), 0.3), 15.0), 1)
        return {
            "order_id": f"ORD-{self.order_seq:07d}",
            "restaurant_id": rest["restaurant_id"],
            "customer_id": customer,
            "city": city,
            "status": "CREATED",
            "amount_mad": amount,
            "items_count": items,
            "distance_km": distance,
            "courier_id": None,
            "event_time": iso(t),
        }, None


class Simulator:
    """Machine a etats des commandes pilotee par une horloge (reelle ou virtuelle)."""

    def __init__(self, world: World, log):
        self.w = world
        self.rnd = world.rnd
        self.log = log
        self.scheduled = []   # (time, seq, event_dict) transitions futures
        self.delayed = []     # (release_time, seq, event_dict) evenements en retard
        self.seq = 0
        self.stats = {"events": 0, "late": 0, "dup": 0}

    def _push(self, heap, t, ev):
        self.seq += 1
        heapq.heappush(heap, (t, self.seq, ev))

    def _schedule_next(self, ev, courier, now):
        """Planifie la transition suivante de la commande."""
        st = ev["status"]
        base = dict(ev)
        if st == "CREATED":
            if self.rnd.random() < CANCEL_RATE * 0.6:
                nxt = dict(base, status="CANCELLED", courier_id=None)
                dt = timedelta(minutes=self.rnd.uniform(1, 8))
            else:
                dt = timedelta(minutes=self.rnd.uniform(6, 18))
                courier = self.w.pick_courier(ev["city"], now + dt)
                nxt = dict(base, status="PICKED_UP", courier_id=courier)
        elif st == "PICKED_UP":
            if self.rnd.random() < CANCEL_RATE * 0.4:
                nxt = dict(base, status="CANCELLED")
                dt = timedelta(minutes=self.rnd.uniform(2, 10))
            else:
                nxt = dict(base, status="DELIVERED")
                dt = timedelta(minutes=3 + ev["distance_km"] * self.rnd.uniform(2.0, 4.0))
        else:
            return
        nxt["_courier"] = courier
        self._push(self.scheduled, now + dt, nxt)

    def next_event(self, now: datetime):
        """Renvoie la liste des evenements a emettre a l'instant `now`."""
        out = []
        # 1) evenements en retard dont la liberation est arrivee
        if self.delayed and self.delayed[0][0] <= now:
            _, _, ev = heapq.heappop(self.delayed)
            out.append(ev)
            return out
        # 2) transition planifiee echue, sinon nouvelle commande
        if self.scheduled and self.scheduled[0][0] <= now:
            t, _, ev = heapq.heappop(self.scheduled)
            courier = ev.pop("_courier")
            ev["event_time"] = iso(t)
        else:
            ev, courier = self.w.new_order(now)
        self._schedule_next(ev, courier, datetime.strptime(ev["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc))

        # 3) injection de retards (~5 %) : publication differee, event_time conserve
        if self.rnd.random() < LATE_RATE:
            delay = timedelta(minutes=self.rnd.uniform(1, 15))
            self._push(self.delayed, now + delay, ev)
            self.stats["late"] += 1
            self.log(f"LATE order_id={ev['order_id']} status={ev['status']} event_time={ev['event_time']} "
                     f"publie_vers={iso(now + delay)} retard_min={delay.total_seconds() / 60:.1f}")
            return out
        out.append(ev)
        # 4) injection de doublons (~2 %)
        if self.rnd.random() < DUP_RATE:
            out.append(dict(ev))
            self.stats["dup"] += 1
        return out


# --------------------------------------------------------------------------- #
def mode_restaurants(args):
    os.makedirs(os.path.dirname(args.restaurants) or ".", exist_ok=True)
    with open(args.restaurants, "w", encoding="utf-8") as f:
        for r in build_restaurants():
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"{args.restaurants} : 200 restaurants ecrits")


def mode_file(args):
    world = World(args.seed)
    logf = open(args.log, "w", encoding="utf-8") if args.log else None
    sim = Simulator(world, (lambda m: logf.write(m + "\n")) if logf else (lambda m: None))
    start = datetime(2026, 11, 8, 0, 0, tzinfo=timezone.utc)
    step = timedelta(seconds=args.days * 86400 / args.n)
    now, written = start, 0
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        while written < args.n:
            for ev in sim.next_event(now):
                if written >= args.n:
                    break
                f.write(json.dumps(ev) + "\n")
                written += 1
            now += step
    print(f"{args.out} : {written} evenements ({sim.stats['late']} en retard, {sim.stats['dup']} doublons)")


def mode_kafka(args):
    from kafka import KafkaProducer
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all", linger_ms=20,
    )
    logf = open(args.log, "a", encoding="utf-8") if args.log else None

    def log(msg):
        line = f"{datetime.now(timezone.utc).strftime('%H:%M:%S')} {msg}"
        print(line, flush=True)
        if logf:
            logf.write(line + "\n"); logf.flush()

    world = World(args.seed if args.seed is not None else int(time.time()))
    # numerotation des commandes unique d'un lancement a l'autre
    # (base = dixiemes de seconde ecoules : on cree < 10 commandes/s, donc pas de collision)
    world.order_seq = max(100_000, int(time.time() * 10) % 10_000_000)
    sim = Simulator(world, log)
    real_start = time.time()
    sim_start = datetime.now(timezone.utc)

    def sim_now():  # --accel > 1 : l'horloge metier avance plus vite que l'horloge murale
        return sim_start + timedelta(seconds=(time.time() - real_start) * args.accel)

    interval, sent, last_report = 1.0 / args.rate, 0, time.time()
    log(f"START topic={args.topic} rate={args.rate}/s accel=x{args.accel} bootstrap={args.bootstrap}")
    try:
        while args.duration <= 0 or time.time() - real_start < args.duration:
            t0 = time.time()
            for ev in sim.next_event(sim_now()):
                producer.send(args.topic, key=ev["order_id"], value=ev)
                sent += 1
            if time.time() - last_report >= 10:
                log(f"STATS envoyes={sent} retards={sim.stats['late']} doublons={sim.stats['dup']} "
                    f"en_cours={len(sim.scheduled)} sim_time={iso(sim_now())}")
                last_report = time.time()
            time.sleep(max(0.0, interval - (time.time() - t0)))
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        log(f"STOP envoyes={sent} retards={sim.stats['late']} doublons={sim.stats['dup']}")


def main():
    p = argparse.ArgumentParser(description="Generateur de commandes FastFood.ma")
    p.add_argument("--mode", choices=["restaurants", "file", "kafka"], required=True)
    p.add_argument("--n", type=int, default=50000, help="mode file : nombre d'evenements")
    p.add_argument("--days", type=float, default=7, help="mode file : periode couverte (jours)")
    p.add_argument("--out", default="data/orders_history.jsonl")
    p.add_argument("--restaurants", default="data/restaurants.json")
    p.add_argument("--rate", type=float, default=20, help="mode kafka : evenements par seconde")
    p.add_argument("--accel", type=float, default=1.0, help="mode kafka : acceleration de l'horloge metier")
    p.add_argument("--duration", type=float, default=0, help="mode kafka : duree en secondes (0 = infini)")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
    p.add_argument("--topic", default="orders")
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--log", default=None, help="fichier de log (evenements en retard, stats)")
    args = p.parse_args()
    if args.log:
        os.makedirs(os.path.dirname(args.log) or ".", exist_ok=True)
    if args.mode == "file" and args.seed is None:
        args.seed = 2026
    {"restaurants": mode_restaurants, "file": mode_file, "kafka": mode_kafka}[args.mode](args)


if __name__ == "__main__":
    sys.exit(main())
