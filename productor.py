"""Consulta Open Library por páginas y envía cada obra a Node-RED."""
import json
import os
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

API_URL = "https://openlibrary.org/subjects/history.json"
PAGE_SIZE = 24
REQUEST_INTERVAL = 30


def retry_delay(error):
    header = error.headers.get("Retry-After")
    if header:
        try:
            return max(60, int(header))
        except ValueError:
            try:
                retry_at = parsedate_to_datetime(header)
                return max(60, (retry_at - datetime.now(timezone.utc)).total_seconds())
            except (TypeError, ValueError, OverflowError):
                pass
    return 60


def fetch_page(offset, user_agent):
    query = urlencode({"limit": PAGE_SIZE, "offset": offset})
    request = Request(f"{API_URL}?{query}", headers={
        "User-Agent": user_agent,
        "Accept": "application/json",
    })
    with urlopen(request, timeout=20) as response:
        return json.load(response)["works"]


def publish(event, url):
    body = json.dumps(event, ensure_ascii=False)
    request = Request(url, data=body.encode("utf-8"), headers={
        "Content-Type": "application/json",
    }, method="POST")
    try:
        with urlopen(request, timeout=30) as response:
            print(f"Evento {body} -> HTTP {response.status} {response.read().decode('utf-8')}")
    except (URLError, TimeoutError) as error:
        print(f"Sin confirmación para {event['id']}: {error}")


def main():
    contact = os.environ.get("OPENLIBRARY_CONTACT", "").strip()
    if "@" not in contact:
        raise SystemExit("Completa OPENLIBRARY_CONTACT con un correo real en openlibrary.env.")

    user_agent = f"CatalogoEscolarUD2/1.0 ({contact})"
    event_url = os.environ.get("EVENT_URL", "http://localhost:1880/eventos")
    offset = 0

    while True:
        started = time.monotonic()
        try:
            works = fetch_page(offset, user_agent)
        except HTTPError as error:
            print(f"Open Library devolvió HTTP {error.code} para offset={offset}.")
            if error.code == 429 or error.code == 503:
                time.sleep(retry_delay(error))
            elif error.code >= 500:
                time.sleep(REQUEST_INTERVAL)
            else:
                raise
            continue
        except (URLError, TimeoutError, ValueError, KeyError) as error:
            print(f"No se pudo leer Open Library para offset={offset}: {error}")
            time.sleep(REQUEST_INTERVAL)
            continue

        print(f"Open Library history: offset={offset}, obras={len(works)}")
        if not works:
            break

        consulted_at = datetime.now(timezone.utc).isoformat()
        for work in works:
            publish({
                "id": str(uuid4()),
                "obra_id": work["key"],
                "titulo": work["title"],
                "ediciones": work["edition_count"],
                "tema": "history",
                "consultado_en": consulted_at,
            }, event_url)
            time.sleep(1)

        offset += len(works)
        time.sleep(max(0, REQUEST_INTERVAL - (time.monotonic() - started)))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
