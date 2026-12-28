# Receiving webhooks from Yizhan

Yizhan sends an HTTP `POST` to your endpoint's URL:

```
Content-Type: application/json
User-Agent: Yizhan/<version>
Yizhan-Message-Id: <uuid>     the same on every attempt and replay of a message
Yizhan-Delivery-Id: <uuid>    one per endpoint; a replay gets a new one
Yizhan-Attempt: <n>           1 for the first try
Yizhan-Timestamp: <unix seconds>
Yizhan-Signature: v1=<hex>
```

```json
{"id":"<message id>","type":"invoice.paid","created_at":"2026-11-13T10:00:00Z","data":{}}
```

## What your endpoint should do

1. **Verify the signature** against the raw request body, before parsing it.
2. **Answer with a 2xx status within 10 seconds.** Do slow work afterwards. Anything else,
   including a redirect, counts as a failure and is retried.
3. **Expect duplicates.** Delivery is at least once. Remember `Yizhan-Message-Id` values you
   have processed and acknowledge repeats without doing the work again. A replay requested
   through the API carries the same message ID, so this also ignores replays. To process
   replays, deduplicate on `Yizhan-Delivery-Id` instead.
4. **Do not assume order.** Messages can arrive in a different order from the one you sent.

## Signature

The signature is `HMAC-SHA256` over `message_id + "." + timestamp + "." + body`, keyed with
your endpoint's secret: the part after `whsec_`, base64-decoded. The secret is returned once,
when the endpoint is created.

A complete receiver using only the Python standard library:

```python
import base64
import hashlib
import hmac
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TOLERANCE_SECONDS = 300  # reject captured requests replayed later


def verify(secret: str, headers: dict[str, str], body: bytes, now: float | None = None) -> bool:
    headers = {name.lower(): value for name, value in headers.items()}
    try:
        message_id = headers["yizhan-message-id"]
        timestamp = headers["yizhan-timestamp"]
        signature = headers["yizhan-signature"]
        age = abs((time.time() if now is None else now) - int(timestamp))
    except (KeyError, ValueError):
        return False
    if age > TOLERANCE_SECONDS:
        return False
    key = base64.b64decode(secret.removeprefix("whsec_"))
    signed = f"{message_id}.{timestamp}.".encode() + body
    expected = "v1=" + hmac.new(key, signed, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected.encode(), signature.encode())  # constant time


processed: set[str] = set()  # use your database in real code


class Handler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if not verify(os.environ["YIZHAN_SECRET"], dict(self.headers), body):
            self.send_response(401)
        else:
            message_id = self.headers["Yizhan-Message-Id"]
            if message_id not in processed:
                processed.add(message_id)
                print("new message:", body.decode())
            self.send_response(204)
        self.end_headers()


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
```
