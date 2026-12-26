# Differences from Droplet

Left out: listening on a unix socket, `/debug/pprof`, Go metrics, some detailed counters, subprotocols, a folder of static files, and usernames in log lines.

Changed:

- It listens on this machine only, and hides addresses unless told otherwise.
- Usernames may contain a dot, because Rotur usernames can.
- A project in use holds at most `DATA_MAX_ROOM_KB`, so everything it accepts can also be saved.
- Variable names and project IDs with half of a surrogate pair are refused.
- When the server is full or restarting, players are told to try again.
- A project leaves memory a minute after its last player when values are saved, instead of an hour.
- A variable pushed out by newer ones before it was sent is not sent.
- A file with some unreadable lines is also kept as `.bad`, and `.bad` files are deleted after the retention time.

It also has limits per address, limits on speed and on the data sent to players, and limits on memory, which is shared fairly between addresses.
