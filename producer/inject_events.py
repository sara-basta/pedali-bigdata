"""Injecte des événements « contrôlés » dans Kafka pour les démonstrations des Parties 4 et 5.

Complète producer.py (fourni par l'enseignant, non modifié). Deux commandes :

  late : démonstration du watermark (Partie 4). Envoie un événement ENDED par retard demandé,
         avec event_time = maintenant - N minutes. Chaque événement porte une ville factice
         DEMO_RETARD_<N>MIN, pour le repérer facilement dans les sorties console.
           docker exec -it jupyter python producer/inject_events.py late --minutes 15 5

  push : événement « poussoir » (Partie 5). Envoie UN événement RESERVED valide (vraie ville,
         vraie station) dont event_time est fixé dans le futur. Il fait avancer le watermark
         et ferme donc les dernières fenêtres, qui sont alors écrites dans la table Gold.
           docker exec -it jupyter python producer/inject_events.py push --at 2026-11-16T12:00:00Z --topic trips_replay
           docker exec -it jupyter python producer/inject_events.py push --minutes 30

À lancer PENDANT que le flux principal tourne (producer.py --mode kafka), une fois que
quelques micro-batches ont été traités : le watermark n'existe qu'après le 1er batch.
"""
import argparse
import json
import sys
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def base_event(trip_id, city, station, status, event_time):
    """Événement conforme au schéma de l'énoncé (champs ENDED renseignés si besoin)."""
    ended = status == "ENDED"
    return {
        "trip_id": trip_id, "user_id": "U-99999", "vehicle_id": "V-EB-9999",
        "vehicle_type": "EBIKE", "start_station": station,
        "end_station": station if ended else None, "city": city, "status": status,
        "duration_s": 600 if ended else None, "distance_km": 2.0 if ended else None,
        "battery_pct": 50, "price_mad": 11.0 if ended else None,
        "event_time": iso(event_time),
    }


def send(producer, topic, event):
    producer.send(topic, key=event["trip_id"].encode(), value=json.dumps(event).encode())
    print(f"  -> {topic} : {event['trip_id']:<22} {event['city']:<20} "
          f"{event['status']:<9} event_time={event['event_time']}")


def main():
    ap = argparse.ArgumentParser(description="Événements de démonstration (watermark, poussoir)")
    ap.add_argument("command", choices=["late", "push"])
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topic", default="trips")
    ap.add_argument("--minutes", type=float, nargs="+", default=None,
                    help="late : retards en minutes (défaut 15 5) ; push : avance en minutes (défaut 30)")
    ap.add_argument("--at", default=None, help="push : event_time absolu, ex. 2026-11-16T12:00:00Z")
    args = ap.parse_args()

    try:
        producer = KafkaProducer(bootstrap_servers=args.bootstrap.split(","), acks="all")
    except Exception as exc:  # noqa: BLE001 - message clair plutôt qu'une trace Java/Kafka
        sys.exit(f"Kafka injoignable sur {args.bootstrap} : {exc}")

    now = datetime.now(timezone.utc).replace(microsecond=0)
    stamp = int(time.time())
    print(f"Heure actuelle (UTC) : {iso(now)}")

    if args.command == "late":
        for m in args.minutes or [15, 5]:
            label = f"{m:g}MIN"
            ev = base_event(f"T-DEMO{label}-{stamp}", f"DEMO_RETARD_{label}", "S-CAS-001",
                            "ENDED", now - timedelta(minutes=m))
            send(producer, args.topic, ev)
        print("Watermark attendu ≈ max(event_time) - 10 min ≈ maintenant - 10 min (si le flux "
              "principal tourne en temps réel, --speed 1) :\n"
              "  retard 15 min -> plus ancien que le watermark : écarté par l'agrégation fenêtrée\n"
              "  retard  5 min -> plus récent que le watermark : pris en compte")
    else:
        if args.at:
            when = datetime.strptime(args.at, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        else:
            when = now + timedelta(minutes=(args.minutes or [30])[0])
        # Événement valide (vraie ville / station) pour passer le nettoyage de la Partie 5.
        # Statut RESERVED : il n'influence ni le nombre de trajets terminés ni le CA.
        send(producer, args.topic,
             base_event(f"T-PUSH-{stamp}", "Casablanca", "S-CAS-001", "RESERVED", when))

    producer.flush()
    producer.close()
    print("OK (flush effectué)")


if __name__ == "__main__":
    main()
