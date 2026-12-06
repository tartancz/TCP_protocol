# Specifikace protokolu `tcp-protocol` (v1)

Tento dokument popisuje drátový (wire) protokol, životní cyklus spojení, strukturu dat, chybové stavy a chování klient/server knihovny **`tcp-protocol`** (`PROTOCOL_VERSION = 1`). Je určen pro jakýkoliv projekt v Pythonu i v jiných jazycích, který se chce k serveru `tcp-protocol` připojit nebo jej integrovat jako komunikační vrstvu.

---

## 1. Přehled a oddělení vrstev

- **Verze protokolu:** `1` (`PROTOCOL_VERSION = 1`)
- **Transport:** čistý TCP stream, bez textových oddělovačů zpráv (žádné textové separátory jako `\n` — víceřádkový text i libovolný UTF-8 obsah prochází beze změny).
- **Formát těla:** UTF-8 kódovaný JSON objekt.

Protokol je rozdělen do dvou vrstev:

1. **Jádro protokolu (v1)** — definované knihovnou `tcp-protocol`:
   - binární framing (`4 B` délka + JSON),
   - handshake (`hello` / `hello_ok`) a autentizace tokenem,
   - typy rámců (`FrameType`),
   - keep-alive (`ping` / `pong`),
   - korelace RPC požadavků a odpovědí přes `id`,
   - chybové rámce (`error`) s kódy v `meta.code`.
2. **Aplikační vrstva** — definovaná konkrétním projektem, který knihovnu používá:
   - konkrétní struktura `payload` u zpráv `message` a `event`,
   - vlastní aplikační klíče v `meta` (např. `meta.event`).

> Jádro `TcpServer` a `TcpClient` samo neinterpretuje obsah `payload` u rámců `message` a `event` — pouze je spolehlivě doručuje protistraně. Význam aplikačních příkazů a událostí určuje až hostitelská aplikace.

---

## 2. Wire formát (binární framing)

Každý přenášený rámec v TCP proudu má přesně tuto binární strukturu:

```text
+-----------------------------------+------------------------------------------+
| Hlavička: 4 B uint32 big-endian   | Tělo: N bajtů UTF-8 JSON                 |
| struct "!I" = délka těla N        | {"type":"...", ...}                      |
+-----------------------------------+------------------------------------------+
```

### Pravidla a limity framingu

| Vlastnost | Hodnota / chování |
| --- | --- |
| Hlavička | 4 bajty, unsigned 32-bit integer v síťovém pořadí bajtů (**big-endian**, Python `struct.Struct("!I")`). |
| Hodnota `N` | Délka UTF-8 JSON těla v bajtech (nezahrnuje samotné 4 bajty hlavičky). |
| Prázdný rámec (`N == 0`) | Neplatný. Příjemce vyhodí `ProtocolError("Invalid empty frame (length 0).")`. |
| Maximální velikost těla | Výchozí `DEFAULT_MAX_FRAME_SIZE = 4 * 1024 * 1024` (**4 MiB = 4 194 304 B**), konfigurovatelné přes `max_frame_size`. Při překročení na straně odesílatele i příjemce vzniká `FrameTooLargeError`. |
| Serializace JSON | Knihovna zapisuje kompaktní UTF-8 JSON (`ensure_ascii=False`, `separators=(",", ":")`), bez koncového `\n`. |
| Kořen JSON | Musí být vždy JSON objekt (`{...}`), jinak vzniká `ProtocolError`. |

### Příklad zakódovaného rámce na úrovni bajtů

Zpráva typu `message` s textem `"Ahoj!\nŘádek 2"` od klienta `worker-1`:

- JSON tělo (UTF-8, délka **85 bajtů**, všimni si 2bajtového `Ř` v UTF-8):
  ```json
  {"type":"message","payload":"Ahoj!\nŘádek 2","sender":"worker-1","target":"server"}
  ```
- Hlavička `N = 85` v big-endian `uint32`: `00 00 00 55`
- Kompletní bajty v TCP streamu:
  ```text
  00 00 00 55  7B 22 74 79 70 65 22 3A 22 6D 65 73 ...
  |_________|  |______________________________________...
   4B délka     85B UTF-8 JSON
   (85 B)
  ```

---

## 3. Struktura rámce (`Frame`) a typy (`FrameType`)

### Pole JSON objektu

| Pole | JSON typ | Povinné | Výchozí hodnota | Popis |
| --- | --- | --- | --- | --- |
| `type` | `string` | **Ano** | — | Typ rámce (jedna z hodnot `FrameType`). Chybějící nebo neznámá hodnota → `ProtocolError`. |
| `payload` | libovolná JSON hodnota | Ne | `null` | Data zprávy: `string`, `object`, `array`, `number`, `boolean` nebo `null`. |
| `sender` | `string \| null` | Ne | `null` | Jméno odesílatele (např. `"worker-1"` nebo `"server"`). Jiný typ než `string`/`null` → `ProtocolError`. |
| `target` | `string \| null` | Ne | `null` | Jméno příjemce (např. `"server"` nebo `"worker-1"`). Jiný typ než `string`/`null` → `ProtocolError`. |
| `id` | `string \| null` | Ne | `null` | Korelační ID pro RPC (`request()` / `reply_to`) a `ping` / `pong`. Jiný typ než `string`/`null` → `ProtocolError`. |
| `meta` | `object \| null` | Ne | `{}` | Doplňková metadata (např. `token`, `version`, `code`, `event`). Jiný typ než objekt/`null` → `ProtocolError`. |

> **Poznámka k serializaci:** Metoda `Frame.to_dict()` při odesílání vynechává pole s hodnotou `None` i prázdný slovník `meta: {}`, aby byly zprávy na drátu kompaktní. Parser `Frame.from_dict()` na straně příjemce přijímá obě varianty — jak vynechané klíče, tak klíče s hodnotou `null`.

### Podporované typy rámců (`FrameType`)

| Hodnota `type` | Typický směr | Význam a zpracování |
| --- | --- | --- |
| `"hello"` | Klient → Server | Povinný první rámec po otevření TCP spojení. Předává identitu klienta a volitelný autentizační token. |
| `"hello_ok"` | Server → Klient | Potvrzení úspěšného handshaku a přijetí relace. Obsahuje přidělené jméno a verzi protokolu. |
| `"message"` | Obousměrně | Běžná aplikační zpráva nebo RPC požadavek/odpověď (pokud nese `id`). |
| `"event"` | Obousměrně | Aplikační událost nebo stavové hlášení (např. pro rozlišení událostí od běžných zpráv). |
| `"ping"` | Obousměrně | Keep-alive / měření latence. Příjemce (`TcpServer` i `TcpClient`) automaticky odpovídá rámcem `pong`. |
| `"pong"` | Obousměrně | Automatická odpověď na `ping` se stejným `id` a `payload`. |
| `"error"` | Obousměrně (typicky Server → Klient) | Hlášení chyby protokolu/handshaku (s `meta.code`) nebo aplikační chyby. |

---

## 4. Životní cyklus spojení a Handshake

```text
Klient                                         Server
  |                                              |
  |------------- TCP connect ------------------->| (čeká max. handshake_timeout = 10 s)
  |                                              |
  |--- hello (sender, payload.name, meta.token)->|
  |                                              | [kontrola typu, tokenu, jména, duplicity]
  |                                              |
  |<-- hello_ok (payload: {name, version}) ------|  (nebo error + uzavření TCP spojení)
  |                                              |
  |=== Relace aktivní (obousměrná komunikace) ===|
  |                                              |
  |--- message / event / error ----------------->| -> callback on_message(name, frame)
  |<-- message / event / error ------------------| <- server.send() / server.broadcast()
  |                                              |
  |--- ping (id="...") ------------------------->|
  |<-- pong (id="...") --------------------------| (automatická odpověď)
  |                                              |
  |--- message (id="req-1") -------------------->| -> on_message(name, frame)
  |<-- message (id="req-1") --------------------| <- server.send(..., reply_to=frame.id)
  |                                              |
  |------------- TCP close / EOF --------------->| -> callback on_disconnect(name, reason)
```

### Přesná pravidla handshaku (`hello` → `hello_ok`)

1. **Časový limit:** Po navázání TCP spojení musí klient odeslat první rámec v rámci `handshake_timeout` (výchozí `10.0 s`). Pokud jej nepošle včas, server odešle `error` (`meta.code = "timeout"`) a spojení zavře.
2. **Typ prvního rámce:** První rámec musí mít `type == "hello"`. Jakýkoliv jiný typ vede k `error` (`meta.code = "handshake"`) a ukončení spojení.
3. **Autentizace (`auth_token`):**
   - Pokud má server nastaven `auth_token`, hledá token nejprve v `hello.meta["token"]`, a pokud tam není, jako fallback v `hello.payload["token"]` (je-li `payload` objekt).
   - Porovnání probíhá v konstantním čase (`secrets.compare_digest`).
   - Pokud token chybí, není řetězec nebo nesouhlasí, server pošle `error` (`meta.code = "auth_failed"`) a spojení zavře. Klient `TcpClient` / `SyncTcpClient` v takovém případě vyhodí `AuthenticationError`.
   - Pokud server `auth_token` nevyžaduje (`auth_token=None`), případný token v `hello` ignoruje.
4. **Jméno klienta:**
   - Server čte jméno klienta nejprve z `hello.sender`, a pokud je `None`, jako fallback z `hello.payload["name"]` (je-li `payload` objekt).
   - Jméno musí být neprázdný řetězec po oříznutí bílých znaků (`.strip()`). Jinak server odešle `error` (`meta.code = "invalid_name"`) a spojení zavře.
5. **Unikátnost jména (`replace_existing`):**
   - Každý připojený klient je na serveru veden pod svým oříznutým jménem.
   - Při `replace_existing=True` (výchozí chování `TcpServer`): připojení nového klienta se stejným jménem uzavře staré spojení a nahradí ho novým.
   - Při `replace_existing=False`: server nového klienta odmítne chybou `error` (`meta.code = "duplicate_name"`) a nové spojení zavře.
6. **Potvrzení (`hello_ok`):**
   - Po úspěšném ověření server pošle rámec `hello_ok` a teprve poté vyvolá `on_connect(name)`.
   - Klient považuje spojení za aktivní až po přijetí `hello_ok`.

### Příklady rámců handshaku

**Klient → Server (`hello`, 139 B):**
```json
{"type":"hello","payload":{"name":"worker-1","version":1},"sender":"worker-1","target":"server","meta":{"version":1,"token":"tajny-token"}}
```

**Minimální `hello` (např. z vlastního klienta v jiném jazyce bez tokenu):**
```json
{"type":"hello","sender":"worker-1"}
```

**Server → Klient (`hello_ok`, 99 B):**
```json
{"type":"hello_ok","payload":{"name":"worker-1","version":1},"sender":"server","target":"worker-1"}
```

**Server → Klient při chybném tokenu (`error`, 106 B):**
```json
{"type":"error","payload":"Invalid authentication token.","sender":"server","meta":{"code":"auth_failed"}}
```

---

## 5. Přenos zpráv (`message`, `event`) a co očekávat na straně příjemce

### Co odesílají metody knihovny

| Směr a metoda | `type` | `sender` | `target` | `id` | `meta` |
| --- | --- | --- | --- | --- | --- |
| `client.send(payload, ...)` | výchozí `"message"` (lze změnit přes `frame_type`) | jméno klienta | `"server"` | `reply_to` (výchozí `None`) | kopie `meta` nebo `{}` |
| `server.send(client_name, payload, ...)` | výchozí `"message"` (lze změnit přes `frame_type`) | `"server"` | `client_name` | `reply_to` (výchozí `None`) | kopie `meta` nebo `{}` |
| `server.broadcast(payload, *, meta=None, exclude=None)` | `"message"` | `"server"` | jméno každého příjemce | `None` | kopie `meta` nebo `{}` |

### Podporované datové typy v `payload`

`payload` může být **jakákoliv JSON-serializovatelná hodnota** (nebo `None`/`null`):

- **Víceřádkový UTF-8 text** (85 B):
  ```json
  {"type":"message","payload":"Ahoj!\nŘádek 2","sender":"worker-1","target":"server"}
  ```
- **Strukturovaný JSON objekt** (92 B):
  ```json
  {"type":"message","payload":{"status":"ok","count":3},"sender":"worker-1","target":"server"}
  ```
- **Událost (`event`) se seznamem nebo objektem:**
  ```json
  {"type":"event","payload":["item-a","item-b"],"sender":"worker-1","target":"server","meta":{"event":"sync"}}
  ```

### Jak příjemce rámce směruje (co aplikace dostane)

#### Na straně serveru (`TcpServer`)
1. `frame.type == FrameType.PING` → server automaticky odpoví `PONG` se stejným `id` a `payload`. Callback `on_message` se **nevolá**.
2. `frame.id` odpovídá čekajícímu `server.request(...)` pro téhož klienta → server doručí rámec jako výsledek `request()`. Callback `on_message` se **nevolá**.
3. `frame.type` je `MESSAGE`, `EVENT` nebo `ERROR` → server zavolá `await on_message(client_name, frame)`.
4. Ostatní typy rámců po dokončení handshaku (`HELLO`, `HELLO_OK`, nepárovaný `PONG`) → ignorují se.

#### Na straně klienta (`TcpClient` / `SyncTcpClient`)
1. `frame.type == FrameType.PING` → klient automaticky odpoví `PONG` se stejným `id` a `payload`. Rámec nejde do fronty ani do `on_message`.
2. `frame.id` odpovídá čekajícímu `client.request(...)` nebo `client.ping()` → vyřeší čekající volání. Rámec nejde do `receive()` ani do `on_message`.
3. `frame.type == FrameType.PONG` (bez čekajícího požadavku) → ignoruje se.
4. Všechny ostatní příchozí rámce (`MESSAGE`, `EVENT`, `ERROR` atd.) → vloží se do interní fronty pro `await client.receive()` / `async for frame in client` **a zároveň** se zavolá `await on_message(frame)` (pokud je registrován).

> **Důležité pro `TcpClient`:** Pokud čteš zprávy výhradně přes `@client.on_message`, interní fronta pro `receive()` se stále plní (a naopak — pokud používáš `receive()`, `on_message` nemusíš registrovat). U `SyncTcpClient` se příchozí rámce čtou blokující metodou `client.receive(timeout=...)`.

---

## 6. Obousměrné RPC (`request()` / `reply_to`)

Knihovna podporuje vzor požadavek–odpověď v obou směrech (**klient → server** i **server → klient**) pomocí korelačního pole `id`.

### Jak RPC funguje

1. Volající (`client.request(...)` nebo `server.request(...)`) vygeneruje unikátní `id` pomocí `uuid.uuid4().hex` (32 hexadecimálních znaků) a odešle rámec typu `message` s tímto `id`.
2. Protistrana obdrží rámec v `on_message` (na serveru) nebo v `receive()` / `on_message` (na klientovi) a odpoví rámcem, který má **shodné `id`** (v Pythonu přes parametr `reply_to=frame.id`).
3. Volající rozpozná shodu podle `frame.id` a vrátí celý odpovědní `Frame`.
4. Pokud odpověď nedorazí do `timeout` sekund (výchozí `15.0 s`), vyvolá se `RequestTimeoutError`. Pokud se spojení mezitím uzavře, vyvolá se `ConnectionClosedError`.

### Příklad RPC komunikace (klient → server)

**Požadavek klienta (`client.request({"action": "status"})`, 126 B):**
```json
{"type":"message","payload":{"action":"status"},"sender":"worker-1","target":"server","id":"a1b2c3d4e5f64789a0b1c2d3e4f56789"}
```

**Odpověď serveru (`await server.send("worker-1", {"ok": True}, reply_to=frame.id)`, 118 B):**
```json
{"type":"message","payload":{"ok":true},"sender":"server","target":"worker-1","id":"a1b2c3d4e5f64789a0b1c2d3e4f56789"}
```

---

## 7. Keep-alive a Heartbeat (`ping` / `pong`)

- **Formát `ping` (93 B):**
  ```json
  {"type":"ping","sender":"worker-1","target":"server","id":"0f1e2d3c4b5a69788796a5b4c3d2e1f0"}
  ```
- **Automatická odpověď `pong` (93 B):**
  ```json
  {"type":"pong","sender":"server","target":"worker-1","id":"0f1e2d3c4b5a69788796a5b4c3d2e1f0"}
  ```
  *(Pokud `ping` obsahoval neprázdný `payload`, odpověď `pong` jej zachová.)*

- **Automatický heartbeat v `TcpClient` / `SyncTcpClient`:**
  - Výchozí interval: `heartbeat_interval = 30.0 s`.
  - Timeout jednoho pingu v heartbeat smyčce: `min(heartbeat_interval, 10.0) s`.
  - Heartbeat lze vypnout předáním `heartbeat_interval=None`.
- **Ruční ping:** `rtt = await client.ping(timeout=5.0)` (nebo `client.ping(timeout=5.0)` u `SyncTcpClient`) vrací round-trip latenci v sekundách (`float`), při vypršení vyhodí `RequestTimeoutError`.

---

## 8. Chybové rámce (`error`), kódy `meta.code` a Python výjimky

### Struktura chybového rámce ze serveru

```json
{"type":"error","payload":"Invalid authentication token.","sender":"server","meta":{"code":"auth_failed"}}
```

### Přehled chybových kódů serveru (`meta.code`)

| `meta.code` | Kdy nastane | Akce serveru |
| --- | --- | --- |
| `"timeout"` | Klient neodeslal `hello` do `handshake_timeout` (výchozí `10.0 s`). | Pošle `error` a zavře spojení. |
| `"handshake"` | První rámec od klienta neměl `type == "hello"`. | Pošle `error` a zavře spojení. |
| `"auth_failed"` | Server má nastaven `auth_token`, ale klient poslal chybějící nebo nesprávný token. | Pošle `error` a zavře spojení. (`TcpClient` vyhodí `AuthenticationError`.) |
| `"invalid_name"` | Chybí `sender` i `payload.name`, nebo je jméno po `.strip()` prázdné. | Pošle `error` a zavře spojení. |
| `"duplicate_name"` | Klient se stejným jménem je už připojen a server má `replace_existing=False`. | Pošle `error` a zavře spojení. |
| `"protocol_error"` | Během relace přišel neplatný rámec (délka `0`, překročení `max_frame_size`, neplatné UTF-8/JSON, neznámý `type`, chybný typ pole). | Pokusí se poslat `error` a zavře spojení. |

### Hierarchie Python výjimek

```text
Exception
└── ProtocolError                 # Základní chyba protokolu (neplatný JSON, neznámý type, prázdný rámec...)
    ├── ConnectionClosedError     # Spojení uzavřeno nebo resetováno během čtení/zápisu/čekání
    ├── FrameTooLargeError        # Velikost rámce překročila max_frame_size
    ├── HandshakeError            # Selhání handshaku (timeout, odmítnutí, nečekaný typ odpovědi)
    │   └── AuthenticationError   # Server vrátil error s meta.code == "auth_failed"
    ├── ClientNotFoundError       # server.send() / server.request() cílí na nepřipojeného klienta
    └── RequestTimeoutError       # request() nebo ping() nedostal odpověď v časovém limitu
```

---

## 9. Výchozí hodnoty, `.from_env()` konfigurace a `auto_reconnect`

### Souhrn výchozích parametrů

| Parametr | `TcpServer` | `TcpClient` | `SyncTcpClient` |
| --- | --- | --- | --- |
| `host` | `"0.0.0.0"` | *(povinný)* / `"127.0.0.1"` v `from_env` | *(povinný)* / `"127.0.0.1"` v `from_env` |
| `port` | `8888` | *(povinný)* / `8888` v `from_env` | *(povinný)* / `8888` v `from_env` |
| `auth_token` | `None` | `None` | `None` |
| `max_frame_size` | `4 MiB` (`4194304`) | `4 MiB` (`4194304`) | `4 MiB` (`4194304`) |
| `handshake_timeout` | `10.0 s` | `10.0 s` | `10.0 s` |
| `replace_existing` | `True` | — | — |
| `heartbeat_interval` | — | `30.0 s` | `30.0 s` |
| `auto_reconnect` | — | `False` | `False` |
| `reconnect_delay` | — | `2.0 s` | `2.0 s` *(interně)* |
| `max_reconnect_delay` | — | `30.0 s` | `30.0 s` *(interně)* |
| `request(..., timeout=)` | `15.0 s` | `15.0 s` | `15.0 s` |
| `ping(timeout=)` | — | `5.0 s` | `5.0 s` |

### Konfigurace přes `.from_env(...)`

Všechny tři třídy mají tovární metodu `.from_env(...)` načítající proměnné bez externích závislostí:

- `{prefix}HOST` (výchozí prefix `"TCP_PROTOCOL_"` → `TCP_PROTOCOL_HOST`)
- `{prefix}PORT` (`TCP_PROTOCOL_PORT`, validováno jako celé číslo `0..65535`)
- `{prefix}AUTH_TOKEN` (`TCP_PROTOCOL_AUTH_TOKEN`, prázdný řetězec se bere jako `None`)

**Priorita rozlišení:** explicitní argument metody `> environ` (nebo `os.environ`) `> env_file` `> výchozí hodnota`.

### Chování `auto_reconnect=True`

- Pokud spojení po úspěšném prvním `connect()` spadne, `TcpClient` / `SyncTcpClient` vyvolá `on_disconnect(reason)` a začne se znovu připojovat s exponenciálním backoffem: počáteční zpoždění `reconnect_delay` (`2.0 s`), po každém neúspěchu se násobí `2×` až do stropu `max_reconnect_delay` (`30.0 s`).
- Po každém úspěšném znovupřipojení se znovu provede `hello` / `hello_ok` handshake a vyvolá se callback `on_connect()` (vhodné místo pro případnou opětovnou registraci aplikačního stavu na serveru).
- Pokud server odmítne token (`AuthenticationError`), smyčka `auto_reconnect` se okamžitě zastaví.

---

## 10. Aplikační konvence a implementace klienta v jiném jazyce

### Doporučený vzor pro vlastní aplikační události

Pokud v projektu potřebuješ odlišit speciální řídicí akce od běžných textových/datových zpráv, doporučený vzor je použít `FrameType.EVENT` s názvem události v `meta["event"]` a parametry v `payload`:

```json
{"type":"event","payload":{"status":"ready","items":["a","b"]},"sender":"worker-1","target":"server","meta":{"event":"status_update"}}
```

Konkrétní seznam podporovaných hodnot `meta["event"]` a formát jejich `payload` je vždy součástí dokumentace cílové aplikace. Níže jsou popsány konvence používané v Discord bridge (`discordStarter`), které slouží jako referenční aplikační kontrakt pro připojené klienty.

### Registrace dostupných příkazů klienta (`register_commands` — autocomplete v Discordu)

Klient může po úspěšném handshaku zaregistrovat své dostupné příkazy / předdefinované zprávy pro Discord autocomplete u příkazu `/server send client:<klient> message:<příkaz_nebo_zpráva> [args:<parametry>]`.

- **Typ rámce:** `FrameType.EVENT` (`"type": "event"`)
- **Identifikace události:** `meta["event"]` nastavené na `"register_commands"` (případně aliasy `"commands"` nebo `"options"`). Pokud `meta["event"]` chybí, server akceptuje i `payload["event"]` se stejnou hodnotou.
- **Formát `payload`:**
  - přímo seznam položek `[...]`, nebo
  - JSON objekt s polem pod klíčem `"commands"`, `"options"` nebo `"messages"`.
- **Formát jednotlivých položek v seznamu:**
  - prostý neprázdný řetězec — např. `"status"` (použije se jako hodnota i zobrazený popisek),
  - objekt `{"value": "<hodnota>", "label": "<název>", "description": "<popis>", "args": [...]}`:
    - `value` *(povinný, neprázdný řetězec)* — název / základ příkazu, který se pošle klientovi,
    - `label` nebo `name` *(volitelný řetězec)* — zkrácený popisek v nabídce,
    - `description` *(volitelný řetězec)* — doplňkový popis příkazu,
    - `args` *(volitelné pole; aliasy `"arguments"`, `"params"`)* — strukturovaný seznam povinných i volitelných argumentů nebo CLI přepínačů příkazu.

**Schéma položek v `args`:**
- **Zkrácený zápis řetězcem:**
  - `"<datum>"` nebo `"datum"` → povinný poziční argument,
  - `"[poznamka]"` → volitelný poziční argument,
  - `"[-d]"` nebo `"-d"` / `"--dry-run"` → volitelný boolean přepínač (`type: "flag"`, `takes_value: false`).
- **Plný objekt argumentu:**
  - `name` *(povinný, pokud není zadán `flag`)* — název parametru,
  - `flag` *(volitelný řetězec, např. `"-d"` nebo `"--limit"`)* — přepínač místo pozičního argumentu (pokud `name` začíná `"-"`, bere se jako `flag` automaticky),
  - `required` *(volitelný `bool`)* — zda je parametr povinný (výchozí: `true` pro poziční argumenty, `false` pro `flag`),
  - `type` *(volitelný `string`)* — `"string"` *(výchozí)*, `"date"` (`YYYY-MM-DD`, v autocomplete automaticky nabízí dnešní a včerejší datum), `"datetime"` (`YYYY-MM-DD HH:MM`), `"int"`, `"float"`, `"bool"` (`true` / `false`), `"flag"`,
  - `takes_value` *(volitelný `bool`)* — u přepínače určuje, zda přijímá hodnotu (např. `--limit 50` vs. samotné `-d`; výchozí `false` při `type: "flag"`, jinak `true`),
  - `choices` *(volitelné pole hodnot)* — předvyplněné povolené volby do autocomplete,
  - `default` *(volitelný skalár)* — výchozí hodnota (předvyplní se v modalu a zobrazí v `/server help`),
  - `placeholder` *(volitelný řetězec)* — vlastní nápovědný text ve vstupním poli modalu,
  - `description` *(volitelný řetězec)* — popis parametru zobrazovaný v autocomplete, v modalu i v `/server help`.

**Co registrace `args` v Discordu aktivuje:**
1. **Pohodlný Tab workflow a kontextový autocomplete v `/server send`:**
   - Příkaz má signaturu `/server send client:<klient> message:<příkaz_nebo_zpráva> [args:<parametry>]`.
   - Nejpohodlnější ovládání v Discordu přes klávesu **Tab**: vybereš `client` → **Tab** → vybereš příkaz v `message` (`Choice.value`, např. `"export"`) → **Tab** → v poli `args` se průběžně napovídají další zbývající poziční argumenty (včetně `choices`, `date` návrhů, `default` a označení `povinné`/`volitelné`) i dosud nepoužité přepínače (`-d`, `--limit`).
   - Pro zpětnou kompatibilitu lze vše napsat i do samotného `message` (např. `export 2026-12-06`); pokud by v takovém případě Discord vložil viditelný popisek `Choice.name`, server jej před zpracováním automaticky znormalizuje zpět na `opt.value`.
2. **Interaktivní formulář (Discord Modal):** pokud uživatel odešle příkaz bez některého povinného argumentu (např. vybere jen `export`, nebo zadá jen přepínač `args: "-d"`), Discord automaticky otevře formulář s jasně označenými povinnými a volitelnými poli (max. **5** polí podle limitu Discordu; případné dříve zadané argumenty nebo flagy zůstanou zachovány).
3. **`/server help <client> [command]`:** vypíše kompletní konzolovou nápovědu všech příkazů klienta včetně typů, výchozích hodnot, možností a rozlišení `<povinný>` vs. `[volitelný]` bez 100znakového limitu autocomplete.

**Drátový formát příchozího příkazu ze serveru klientovi:**
Server **neposílá** klientovi rozparsovaný JSON objekt s argumenty — z polí `message` a `args` (případně z Discord Modalu) vždy sestaví jeden **CLI řetězec (`str`)** a pošle jej jako `payload` běžného rámce `type: "message"` (hodnoty obsahující mezery nebo uvozovky jsou automaticky obaleny do dvojitých uvozovek `"..."`):
```json
{"type":"message","payload":"export 2026-12-06 csv -d --limit 50","sender":"server","target":"worker-1"}
```
Na straně klienta je proto vhodné příchozí `frame.payload` rozdělit standardním shellovým parserem (v Pythonu např. `shlex.split(frame.payload)` + `argparse`, v jiných jazycích ekvivalentním CLI/argv parserem).

**Doporučení pro `value` a `label`:**
- Používej krátké strojové `value` bez mezer (např. `"logs"`, `"export"`, `"restart"`).
- Pole `label` raději vynech nebo jej drž velmi krátké; podrobnější vysvětlení napiš do `description` — Discord autocomplete automaticky vykresluje syntaxi `<povinný> [volitelný]` a celý zobrazovaný název `Choice.name` ořezává na **100 znaků**.

**Drátový JSON příklad:**
```json
{
  "type": "event",
  "sender": "worker-1",
  "target": "server",
  "meta": {"event": "register_commands"},
  "payload": [
    "status",
    {"value": "restart", "label": "Restart", "description": "Restartuje službu"},
    {
      "value": "export",
      "description": "Exportuje denní report",
      "args": [
        {"name": "date", "type": "date", "required": true, "description": "Datum reportu"},
        {"name": "format", "required": false, "choices": ["csv", "json"], "default": "csv", "description": "Výstupní formát"},
        {"flag": "-d", "type": "flag", "description": "Pouze zkušební běh"},
        {"flag": "--limit", "type": "int", "takes_value": true, "required": false, "description": "Max. počet řádků"}
      ]
    }
  ]
}
```

**Příklad v Pythonu (`TcpClient` s `auto_reconnect=True` i `SyncTcpClient`):**
```python
from tcp_protocol import FrameType, TcpClient

COMMANDS = [
    "status",
    {"value": "restart", "label": "Restart", "description": "Restartuje službu"},
    {
        "value": "export",
        "description": "Exportuje denní report",
        "args": [
            {"name": "date", "type": "date", "required": True, "description": "Datum reportu"},
            {"name": "format", "required": False, "choices": ["csv", "json"], "default": "csv"},
            {"flag": "-d", "type": "flag", "description": "Dry run"},
            {"flag": "--limit", "type": "int", "takes_value": True, "required": False},
        ],
    },
]

client = TcpClient("127.0.0.1", 8888, name="worker-1", auto_reconnect=True)

@client.on_connect
async def register() -> None:
    await client.send(
        COMMANDS,
        frame_type=FrameType.EVENT,
        meta={"event": "register_commands"},
    )
```

**Životní cyklus a limity Discordu:**
- Tento řídicí rámec bridge zpracuje interně a **neposílá** jej jako zprávu do Discord kanálu.
- Každá nová registrace **přepíše** předchozí seznam příkazů daného klienta; odesláním prázdného seznamu `[]` klient nabídku vymaže.
- Možnosti platí pouze pro aktuální TCP relaci — při odpojení nebo nahrazení spojení se vymažou (při `auto_reconnect=True` je proto registruj v callbacku `on_connect`).
- Duplicitní položky (se stejným `value`) a položky s prázdným `value` se ignorují.
- Limity Discord autocomplete: zobrazí se nejvýše **25** návrhů, položky s `value` delším než **100 znaků** se v nabídce přeskočí a popisek delší než 100 znaků se zkrátí (`…`). Uživatel může v Discordu i nadále napsat libovolnou vlastní zprávu mimo nabídku.

### Lidsky čitelný konzolový výstup pro Discord (`message` / `event` / `error`)

Aby výstup klienta v Discord kanálu vypadal přehledně jako v terminálové konzoli a ne jako surový strojový JSON, formátuje bridge příchozí rámce následovně:

- **Výchozí konzolové vykreslení:**
  - `str` → odešle se v neproporcionálním konzolovém bloku ```` ```text ```` (pokud text obsahuje ANSI escape sekvence `\x1b[`, automaticky se použije ```` ```ansi ```` pro barevné zvýraznění v Discordu). Pokud je řetězec už obalen v jediném markdown code blocku (```` ```...``` ````), bridge jej znovu nezabaluje.
  - `dict` / `list` → vykreslí se do ```` ```text ```` bloku v lidsky čitelném konzolovém rozložení (`klíč: hodnota` a položky seznamu `- položka` s odsazením vnořených struktur) místo surového JSONu.
  - `FrameType.ERROR` (`"type": "error"`) → doplní prefix `[ERROR]` (případně `[ERROR: <meta.code>]`).
  - `None` nebo prázdný řetězec `""` → do Discordu se neposílá.
  - Dlouhý výstup přesahující limit jedné Discord zprávy se automaticky rozdělí do více uzavřených code blocků, aby se nerozbilo formátování.
- **Volitelné řízení formátu přes `meta["format"]`:**
  - `"console"` nebo `"text"` *(výchozí)* — konzolový blok ```` ```text ````,
  - `"ansi"` — konzolový blok ```` ```ansi ```` s podporou ANSI barev,
  - `"markdown"` nebo `"raw"` — odešle text přímo jako běžný Discord Markdown bez code blocku,
  - `"json"` — vynutí původní formátovaný ```` ```json ```` blok.

**Doporučení pro autory klientů:**
Pro stavové výpisy, logy nebo výstupy příkazů posílej buď čistý lidsky čitelný konzolový text (klidně víceřádkový nebo s ANSI barvami), nebo čistou datovou strukturu (`dict`/`list`), kterou bridge sám naformátuje jako čitelný konzolový výstup.

**Drátový JSON příklad (konzolový výstup s ANSI barvami):**
```json
{
  "type": "message",
  "sender": "worker-1",
  "target": "server",
  "payload": "\u001b[32m[OK]\u001b[0m Služba běží (uptime: 2h 14m)\nPoslední záloha: před 5 min",
  "meta": {"format": "ansi"}
}
```

**Příklad v Pythonu:**
```python
from tcp_protocol import FrameType, SyncTcpClient

with SyncTcpClient("127.0.0.1", 8888, name="worker-1") as client:
    # Lidsky čitelný konzolový výstup (automaticky v ```text```)
    client.send("Build dokončen\nArtefakt: dist/app.tar.gz\nČas: 14.2 s")

    # Barevný terminálový výstup (automaticky v ```ansi```)
    client.send("\x1b[32m[OK]\x1b[0m Služba běží\n\x1b[33m[WARN]\x1b[0m Fronta: 12 úloh")

    # Strukturovaný dict se v Discordu vykreslí jako přehledný konzolový seznam
    client.send({"stav": "běží", "hráči": 3, "mapa": "nauvis"})

    # Vynucený surový JSON (když je potřeba strojový výpis)
    client.send({"raw": [1, 2, 3]}, meta={"format": "json"})

    # Chybové hlášení (v Discordu jako [ERROR: disk_full] ...)
    client.send("Nedostatek místa na disku", frame_type=FrameType.ERROR, meta={"code": "disk_full"})
```

### Checklist pro implementaci kompatibilního klienta mimo Python

Chceš-li napsat klienta v jiném jazyce (Go, Rust, Node.js, C#, C++…), dodrž tyto kroky:

1. Otevři TCP spojení na `host:port`.
2. Každý odchozí rámec zakóduj jako `uint32_be(len(json_bytes)) + json_bytes` (UTF-8).
3. Při čtení nejprve načti přesně 4 bajty jako `uint32` big-endian `N`, ověř `0 < N <= max_frame_size`, poté načti přesně `N` bajtů a parsuj je jako UTF-8 JSON objekt.
4. Ihned (do `10 s`) odešli rámec `{"type":"hello","sender":"<jmeno>","payload":{"name":"<jmeno>","version":1},"meta":{"version":1,"token":"<token>"}}` (pokud není token, `token` vynech).
5. Přečti první odpověď ze serveru:
   - `type == "hello_ok"` → relace je připravena,
   - `type == "error"` → přečti `payload` a `meta.code`, spojení bude serverem uzavřeno.
6. V hlavní smyčce příjmu:
   - na příchozí `type == "ping"` okamžitě odpověz `{"type":"pong","sender":"<jmeno>","target":"server","id":<frame.id>,"payload":<frame.payload>}`,
   - na příchozí RPC požadavek s neprázdným `id` odpověz rámcem se stejným `id`,
   - volitelně posílej periodický `ping` každých cca `30 s`.
