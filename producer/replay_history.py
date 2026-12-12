"""Rejoue data/trips_history.jsonl (historique de la Partie 2) dans un topic Kafka DÉDIÉ.

Sert au contrôle de cohérence de la Partie 5 : on fait passer tout l'historique dans le
pipeline streaming (Silver / Gold) puis on compare avec le calcul batch du jalon 1.

Topic dédié (trips_replay par défaut) : les event_time de l'historique datent de novembre
2026. Mélangés au flux temps réel du topic trips, ils seraient tous plus anciens que le
watermark et donc écartés. Le topic est créé s'il n'existe pas (3 partitions).

    docker exec -it jupyter python producer/replay_history.py               # le plus vite possible
    docker exec -it jupyter python producer/replay_history.py --rate 500    # 500 événements/s

Les lignes sont envoyées dans l'ordre du fichier (ordre d'arrivée simulé par producer.py),
avec la clé trip_id : tous les événements d'un même trajet vont dans la même partition.
"""
import argparse
import json
import sys
import time

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


def ensure_topic(bootstrap, topic, partitions):
    admin = KafkaAdminClient(bootstrap_servers=bootstrap.split(","))
    try:
        if topic not in admin.list_topics():
            admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
            print(f"Topic {topic} créé ({partitions} partitions)")
        else:
            print(f"Topic {topic} déjà présent")
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def main():
    ap = argparse.ArgumentParser(description="Rejoue l'historique JSONL dans Kafka")
    ap.add_argument("--file", default="data/trips_history.jsonl")
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topic", default="trips_replay")
    ap.add_argument("--partitions", type=int, default=3)
    ap.add_argument("--rate", type=float, default=0, help="événements/s (0 = sans limite)")
    args = ap.parse_args()

    ensure_topic(args.bootstrap, args.topic, args.partitions)
    producer = KafkaProducer(bootstrap_servers=args.bootstrap.split(","), acks="all",
                             linger_ms=20, batch_size=64 * 1024)
    t0 = time.time()
    sent = 0
    try:
        with open(args.file, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                key = json.loads(line)["trip_id"]          # clé du message = trip_id
                producer.send(args.topic, key=key.encode(), value=line.encode("utf-8"))
                sent += 1
                if args.rate > 0:
                    delay = t0 + sent / args.rate - time.time()
                    if delay > 0:
                        time.sleep(delay)
                if sent % 10000 == 0:
                    print(f"  {sent} événements envoyés ({sent / (time.time() - t0):.0f}/s)")
    except KeyboardInterrupt:
        print("Interrompu (Ctrl+C)", file=sys.stderr)
    finally:
        producer.flush()
        producer.close()
    print(f"Terminé : {sent} événements envoyés dans {args.topic} en {time.time() - t0:.1f} s")


if __name__ == "__main__":
    main()
