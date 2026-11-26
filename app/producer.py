import os, json, time, requests
from urllib.parse import urlparse
from sseclient import SSEClient
from kafka import KafkaProducer
from datetime import datetime

BROKER = os.getenv("BROKER", "localhost:9092")
TOPIC  = os.getenv("TOPIC", "hn_events")
UPDATES_URL = "https://hacker-news.firebaseio.com/v0/updates.json"
ITEM_URL    = "https://hacker-news.firebaseio.com/v0/item/{id}.json"

producer = KafkaProducer(
    bootstrap_servers=BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

STOPWORDS = set("""
a an the of and or to in for with on at by from is are be this that it as your my we our you
""".split())

def domain_of(url: str|None) -> str|None:
    if not url: return None
    try: return urlparse(url).netloc.lower()
    except: return None

def keywords(title: str|None) -> list[str]:
    if not title: return []
    toks = [t.strip(".,:;!?()[]{}\"'").lower() for t in title.split()]
    return [t for t in toks if t and t not in STOPWORDS and len(t) > 2]

def fetch_item(item_id: int) -> dict|None:
    r = requests.get(ITEM_URL.format(id=item_id), timeout=10)
    if r.status_code != 200: return None
    return r.json()

def main():
    # SSE stream of updates emits lists of changed ids and profiles
    messages = SSEClient(UPDATES_URL, retry=3000)
    for msg in messages:
        if not msg.data: continue
        try:
            data = json.loads(msg.data)
            ids = data.get("items", [])
        except Exception:
            continue
        for iid in ids:
            item = fetch_item(iid)
            if not item or item.get("type") != "story": continue
            out = {
                "id": item.get("id"),
                "by": item.get("by"),
                "time": item.get("time"),
                "title": item.get("title"),
                "url": item.get("url"),
                "score": item.get("score"),
                "descendants": item.get("descendants"),
                "domain": domain_of(item.get("url")),
                "keywords": keywords(item.get("title")),
                "ingested_at": int(time.time())
            }
            producer.send(TOPIC, value=out)
        producer.flush()

if __name__ == "__main__":
    main()
