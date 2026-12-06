# tcp-protocol

Lehká Python 3.12+ knihovna (bez externích závislostí) pro **asynchronní i synchronní TCP komunikaci** typu klient/server s binárním framingem (4B big-endian délka + UTF-8 JSON).

> **Kompletní specifikace protokolu (v1):** Pokud tuto knihovnu integruješ do dalšího projektu nebo píšeš vlastního klienta (v Pythonu i jiném jazyce), podrobný popis drátového formátu, handshaku, datových struktur, RPC i chybových stavů najdeš v [`PROTOCOL.md`](PROTOCOL.md).

## Vlastnosti
- **Bezpečný framing (`!I` + UTF-8 JSON):** žádné textové oddělovače ani rozbíjení víceřádkových zpráv.
- **Pojmenovaní klienti a handshake (`HELLO` / `HELLO_OK`)** s volitelným sdíleným tokenem (`auth_token`).
- **Async `TcpServer` & `TcpClient` + blokující `SyncTcpClient`** pro klasické ne-async skripty.
- **Obousměrné `send()`, `broadcast()` a `request()` / reply RPC** podle `frame.id`.
- **Heartbeat (`PING` / `PONG`)** a volitelný **auto-reconnect** s exponenciálním backoffem.

## Instalace do jiného projektu

Přes `uv`:
```bash
uv add git+https://github.com/tartancz/TCP_protocol.git
```

Nebo přes `pip`:
```bash
pip install git+https://github.com/tartancz/TCP_protocol.git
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

### Async Klient (odesílání, příjem i auto-reconnect)
```python
import asyncio
from tcp_protocol import FrameType, TcpClient

async def main() -> None:
    client = TcpClient(
        "127.0.0.1",
        8888,
        name="worker-1",
        auth_token="tajny-token",
        auto_reconnect=True,
    )

    @client.on_message
    async def on_msg(frame) -> None:
        print(f"Příchozí [{frame.type.value}] od {frame.sender}: {frame.payload}")

    async with client:
        await client.send("Ahoj ze skriptu!\nDalší řádek bez omezení.")
        await client.send({"ready": True}, frame_type=FrameType.EVENT, meta={"event": "status"})
        reply = await client.request({"action": "ping"})
        print("Odpověď:", reply.payload)

        # Alternativně lze zprávy číst přes `await client.receive()` nebo `async for frame in client:`
        msg = await client.receive(timeout=5.0)
        print("Ze fronty:", msg.payload)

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

## Wire protokol (v1) — přehled

> Detailní specifikace všech stavů, limitů, RPC korelace, výjimek a příkladů na úrovni bajtů je v **[`PROTOCOL.md`](PROTOCOL.md)**.

Každý rámec má hlavičku (výchozí max. velikost těla **4 MiB**, prázdný rámec o délce `0` je neplatný):
```text
+------------------+------------------------------+
| 4 B uint32 (!I)  | N B UTF-8 JSON               |
| délka těla (N)   | {"type": ..., "payload": ...}|
+------------------+------------------------------+
```

### Co přijde v `Frame` (jaká data očekávat)

| Pole | Typ | Význam |
| --- | --- | --- |
| `type` | `FrameType` (`str`) | `"hello"`, `"hello_ok"`, `"message"`, `"event"`, `"ping"`, `"pong"`, `"error"` |
| `payload` | libovolný JSON / `None` | Vlastní data (`str` vč. `\n`, `dict`, `list`, `int`/`float`, `bool`, `None`) |
| `sender` | `str \| None` | Jméno odesílatele (`"server"` nebo jméno klienta) |
| `target` | `str \| None` | Jméno příjemce (`"server"` nebo jméno klienta) |
| `id` | `str \| None` | Korelační ID pro `request()` / `reply_to` a `ping` / `pong` |
| `meta` | `dict[str, Any]` | Metadata (např. `token`, `version`, `code`, vlastní aplikační klíče) |

### Handshake, směrování a chyby

- **Handshake (do `10 s`):** klient musí jako první poslat `hello` s neprázdným jménem (`sender` nebo `payload.name`) a případným tokenem (`meta.token` nebo `payload.token`). Server odpoví `hello_ok` (`{"name": "<jméno>", "version": 1}`). Při `replace_existing=True` (výchozí) nové spojení se stejným jménem nahradí staré.
- **Keep-alive & RPC:** `ping` automaticky vrací `pong` se stejným `id` (výchozí `heartbeat_interval=30.0 s`). Odpovědi se shodným `id` vyřeší čekající `request()` a neobjeví se v `on_message` / `receive()`.
- **Chybové kódy serveru (`error` → `meta.code`):** `timeout`, `handshake`, `auth_failed` (klient vyhodí `AuthenticationError`), `invalid_name`, `duplicate_name`, `protocol_error`.
- **Výjimky v Pythonu:** `ProtocolError` (základ), `ConnectionClosedError`, `FrameTooLargeError`, `HandshakeError`, `AuthenticationError`, `ClientNotFoundError`, `RequestTimeoutError`.

## Aplikační konvence pro Discord bridge (`discordStarter`)

Pokud se klient připojuje k Discord bridge (`discordStarter`), může využít dvě aplikační konvence (podrobně popsány v [`PROTOCOL.md`](PROTOCOL.md#10-aplika%C4%8Dn%C3%AD-konvence-a-implementace-klienta-v-jin%C3%A9m-jazyce)):

1. **Registrace dostupných příkazů a argumentů pro `/server send` i `/server help`:**
   Po připojení (a případně v `@client.on_connect` při `auto_reconnect=True`) odešli `FrameType.EVENT` s `meta={"event": "register_commands"}` a seznamem položek (`str` nebo `{"value", "label", "description", "args"}`):
   ```python
   from tcp_protocol import FrameType, SyncTcpClient

   with SyncTcpClient("127.0.0.1", 8888, name="worker-1") as client:
       client.send(
           [
               "status",
               {
                   "value": "export",
                   "description": "Exportuje report",
                   "args": [
                       {"name": "date", "type": "date", "required": True, "description": "Datum"},
                       {"name": "format", "required": False, "choices": ["csv", "json"], "default": "csv"},
                       {"flag": "-d", "type": "flag", "description": "Dry run"},
                   ],
               },
           ],
           frame_type=FrameType.EVENT,
           meta={"event": "register_commands"},
       )
   ```
   - V Discordu funguje `/server send <client> <message> [args]` pohodlně přes **Tab** (výběr příkazu v `message` → Tab → našeptávání parametrů v `args`), při chybějícím povinném argumentu se otevře formulář (Modal) a `/server help <client>` vypíše kompletní nápovědu.
   - Server klientovi následně doručí rámec `message` s jedním složeným CLI řetězcem v `payload` (např. `"export 2026-12-06 csv -d"`, na straně klienta parsuj např. přes `shlex.split`). Doporučení: používej krátké strojové `value` bez mezer, `label` vynech nebo drž krátké a popis dávej do `description`.
2. **Lidsky čitelný konzolový výstup na Discord:**
   Textové zprávy (`str`) i strukturovaná data (`dict`/`list`) bridge standardně vykresluje v neproporcionálním konzolovém bloku (```` ```text ```` s automatickou detekcí barev ```` ```ansi ````, u `dict`/`list` jako přehledné `klíč: hodnota` místo surového JSONu). Volitelně lze formát určit přes `meta={"format": "console" | "ansi" | "markdown" | "json"}`.

## Testy

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```
