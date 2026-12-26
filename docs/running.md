# Running the server

## Settings

Settings are environment variables. The first group has the same names as in Droplet.

| Name | Default | Meaning |
| --- | --- | --- |
| `PORT` | 9080 | Where players connect |
| `METRICS_PORT` | off | Prometheus metrics |
| `ADMIN_PORT` | off | Admin page: who is online, saved projects, blocking, deleting |
| `TRUST_PROXY` | false | Use the player's address from `Cf-Connecting-Ip` or `X-Forwarded-For`. Only believed when the connection comes from this machine |
| `ANONYMIZE_ADDRESSES` | true | Leave player addresses out of the logs and the admin page |
| `BLOCKLIST_FILE` | off | Blocked projects and usernames. Read again when it changes |
| `DATA_DIRECTORY` | off | Where values are saved. Without it they are lost on a restart |
| `DATA_RETENTION_DAYS` | 30 | Delete a project's values after nobody has used them for this long |
| `DATA_MAX_MB`, `DATA_MAX_ROOMS`, `DATA_MAX_ROOM_KB` | 1024, 250000, 1024 | Limits on saved values |
| `BUFFER_SENDS` | 10 | How often a busy project sends changes, per second |
| `LOG_LEVEL` | info | debug, info, warn, error or off |
| `SAVE_SECONDS` | 30 | How long a change can wait before it is saved. It is saved about a second after the last player leaves, at most every 10 seconds |
| `MAX_CONNECTIONS` | 4000 | Players at once |
| `MAX_VALUES_MB` | 128 | Memory for values of projects in use. One address can use a quarter of what is free |
| `MAX_PER_ADDRESS` | 100 | Players at once from one address. For IPv6 an address is a /64, and a /48 gets ten times as much |
| `JOINS_PER_ADDRESS_MINUTE` | 300 | Connections from one address |
| `NEW_PROJECTS_PER_ADDRESS_HOUR` | 120 | Projects nobody has used before, from one address |
| `NEW_MB_PER_ADDRESS_DAY` | 20 | New saved data from one address |
| `PROJECT_KB_PER_SECOND`, `TOTAL_KB_PER_SECOND` | 1024, 3072 | Data sent to players. Above this, updates arrive less often, and always with the newest value |

As in Droplet, a project has at most 128 variables and 256 players, a value has at most 100,000 characters, and a message has at most 1 MB. A connection can send 600 messages or 512 KB a second. Beyond that it is read more slowly, and nothing is dropped.

## Close codes

| Code | Meaning |
| --- | --- |
| 4000 | The message was not understood |
| 4002 | The username is not allowed |
| 4003 | The project, or the server, has no room. Players don't retry |
| 4004 | The project is not available |
| 4005 | The library sent a Scratch login. Change your password |
| 4006 | No `User-Agent` |
| 1012 | The server is restarting |
| 1013 | Too much at once. Try again later |

When the server is full it answers the connection with 503, and with 429 when one address has too many. Players try again later in both cases.

## Public pages

| Path | Shows |
| --- | --- |
| `/` | The home page, with live totals and the last 24 hours |
| `/api/activity` | The totals behind it: players, projects being played, saved projects, updates, uptime, updates in each of the last 60 seconds, and the most players and the updates in every 5 minutes of the last day. Worked out at most once a second |
| `/api/stats` | `concurrents`, the same as Droplet |

They are totals for the whole server since it started, and hold no project, username, variable, value or address. The history is a fixed size and is not saved. At most 64 pages are answered at once, apart from the places kept for players.

## Saved values

Each project is one text file in `DATA_DIRECTORY`, in the same format as Droplet, so either server can open the other's folder. A file is written in full next to the old one and then swapped in, so a crash or a full disk leaves the last good copy. After a crash, up to `SAVE_SECONDS` and one more second of changes are lost. After a normal restart nothing is. A damaged file is kept as `.bad`, and whatever can still be read is used.

A backup is a copy of the folder. It is safe to copy while the server runs.

If the disk takes snapshots of itself, keep the data folder and the backups out of them. Otherwise deleted values live on for as long as the snapshots do. On btrfs, give each folder its own subvolume, since a snapshot leaves those out. Keep few snapshots of the rest too: the MistWarp server keeps 10 hourly and 10 daily ones, and none older. If the disk is ever restored from a snapshot, both folders come back empty and have to be moved over from the old copy.

## The address is permanent

`wss://cloud.mistwarp.org` has to keep working for good. Packaged projects carry it inside them, they can be hosted anywhere, and nobody can update a copy that is already out. So if the server moves, take the name with it, and keep the messages, project IDs and close codes that today's players understand.

## Install, update and roll back

[deploy/cloud-server.service](../deploy/cloud-server.service) is an example for systemd.

1. Build, and copy the program to a new name with its version in it, such as `cloud-server-1.0.0`.
2. Point the `cloud-server` link at it and restart the service. Players are told to reconnect, and do so within a few seconds.
3. Check `/api/stats`, the log, and a project with a cloud variable.
4. To roll back, point the link at the previous program and restart. Saved values work with both.

Never expose `ADMIN_PORT` or `METRICS_PORT`. The admin page refuses requests that came through a proxy, and requests for any name but this machine's.
