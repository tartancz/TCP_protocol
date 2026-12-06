# tcp-protocol

Lehká Python 3.12+ knihovna (bez externích závislostí) pro **asynchronní i synchronní TCP komunikaci** typu klient/server s binárním framingem (4B big-endian délka + UTF-8 JSON).

## Vlastnosti
- **Bezpečný framing (`!I` + UTF-8 JSON):** žádné oddělovače typu `.N.` ani rozbíjení víceřádkových zpráv.
- **Pojmenovaní klienti a handshake (`HELLO` / `HELLO_OK`)** s volitelným sdíleným tokenem (`auth_token`).
- **Async `TcpServer` & `TcpClient` + blokující `SyncTcpClient`** pro klasické ne-async skripty.
- **Obousměrné `send()`, `broadcast()` a `request()` / reply RPC** podle `frame.id`.
- **Heartbeat (`PING` / `PONG`)** a volitelný **auto-reconnect** s exponenciálním backoffem.

## Instalace do jiného projektu

Přes `uv` (lokální editable balíček):
```bash
uv add --editable ../TCP_protocol
```

Nebo přes `pip`:
```bash
pip install -e /home/tartan/programovani/python/TCP_protocol
```

## Použití

### Async Server
```python
import asyncio
from tcp_protocol import Frame, TcpServer

async def main() -> None:
    server = TcpServer(host="0.0.0.0", port=8888, auth_token="tajny-token")

    @server.on_connect
    async def handle_connect(client_name: str) -> None:
        print(f"Připojen: {client_name}")

    @server.on_message
    async def handle_message(client_name: str, frame: Frame) -> None:
        print(f"[{client_name}] {frame.payload}")
        if frame.id:
            await server.send(client_name, {"ok": True}, reply_to=frame.id)

    async with server:
        await asyncio.Event().wait()

asyncio.run(main())
```

### Async Klient
```python
import asyncio
from tcp_protocol import TcpClient

async def main() -> None:
    async with TcpClient("127.0.0.1", 8888, name="worker-1", auth_token="tajny-token") as client:
        await client.send("Ahoj ze skriptu!\nDalší řádek bez omezení.")
        reply = await client.request({"action": "ping"})
        print("Odpověď:", reply.payload)

asyncio.run(main())
```

### Synchronní Klient (bez `asyncio`)
```python
from tcp_protocol import SyncTcpClient

with SyncTcpClient("127.0.0.1", 8888, name="sync-worker", auth_token="tajny-token") as client:
    client.send({"status": "ready", "items": [1, 2, 3]})
    msg = client.receive(timeout=5.0)
    print("Od serveru:", msg.payload)
```

## Konfigurace přes `.env` / proměnné prostředí

`TcpServer`, `TcpClient` i `SyncTcpClient` mají metodu `.from_env(...)`, která načítá:
- `TCP_PROTOCOL_HOST` (výchozí `"0.0.0.0"` pro server, `"127.0.0.1"` pro klienta)
- `TCP_PROTOCOL_PORT` (výchozí `8888`)
- `TCP_PROTOCOL_AUTH_TOKEN` (volitelné heslo / token)

```python
from tcp_protocol import SyncTcpClient, TcpServer

server = TcpServer.from_env(env_file=".env")
with SyncTcpClient.from_env("muj-skript", env_file=".env") as client:
    client.send("Ahoj z .env konfigurace")
```

Volitelně lze předat vlastní `prefix="SERVER_"` (např. pro `SERVER_HOST`, `SERVER_PORT`, `SERVER_AUTH_TOKEN`) nebo přepsat jednotlivé parametry argumenty.

## Wire protokol (v1)

Každý rámec má hlavičku:
```text
+------------------+------------------------------+
| 4 B uint32 (!I)  | N B UTF-8 JSON               |
| délka těla (N)   | {"type": ..., "payload": ...}|
+------------------+------------------------------+
```

Pole JSON objektu:
- `type`: `"hello" | "hello_ok" | "message" | "event" | "ping" | "pong" | "error"`
- `payload`: libovolná JSON hodnota (`str`, `dict`, `list`, ...)
- `sender`, `target`, `id`, `meta`: volitelná metadata a korelační ID pro `request()`

## Testy

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```
