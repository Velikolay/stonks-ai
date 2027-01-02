# The estimates capture's server

This sets up the host that runs the estimates capture (docs/estimates.md,
section 18): a DigitalOcean droplet in New York and a Spaces bucket. On the
droplet, two systemd timers run:

- `stonks-capture.timer` runs the nightly capture at 21:30, 22:15 and
  23:00 New York time. Each run asks only for what the earlier runs left.
- `stonks-universe.timer` runs the weekly update of the listings, on
  Sundays at 21:00.

After each run, the files go to the bucket. The Mac pulls the bucket every
week and stays the fallback runner. The droplet holds no database
credentials.

| File | What it is |
| --- | --- |
| `stonks-capture.service`, `.timer` | The nightly capture, then the sync |
| `stonks-universe.service`, `.timer` | The weekly update, then the sync |
| `requirements.txt` | What the server installs: the capture needs no database, pandas or polars |
| `local.stonks-ai.estimates-capture.plist` | The Mac's capture (04:30, 05:15 and 06:00 local time) |
| `local.stonks-ai.estimates-universe.plist` | The Mac's weekly update, until the server runs it |
| `local.stonks-ai.estimates-capture-pull.plist` | The Mac's weekly pull of the bucket, then a backup of the database's raw estimates to the bucket |

`make estimates-capture-schedule AGENT=capture|universe|pull` prints a Mac
agent with the checkout filled in.

## 1. The bucket

1. In DigitalOcean, create a Spaces bucket in NYC3. File listing:
   restricted. CDN: off.
2. Create one access key per host (the droplet and the Mac), each
   limited to read and write on this bucket. Revoking one key then leaves
   the other host running.
3. Turn on versioning, so an overwritten or deleted object can still be
   recovered. The capture never deletes, but a key could. Run this from
   the Mac, with a key in the environment:

   ```bash
   aws s3api put-bucket-versioning --bucket <bucket> \
     --versioning-configuration Status=Enabled \
     --endpoint-url https://nyc3.digitaloceanspaces.com
   aws s3api get-bucket-versioning --bucket <bucket> \
     --endpoint-url https://nyc3.digitaloceanspaces.com   # "Status": "Enabled"
   ```

The capture's files sit under `estimates-capture/` and the database
backups under `backups/estimates/` (`CAPTURE_S3_PREFIX`,
`CAPTURE_S3_BACKUPS`). Expect about 2 GB a year, well inside the plan's
250 GB.

## 2. The droplet

Use Ubuntu 24.04 LTS, Basic, $6 a month (1 vCPU, 1 GB RAM, 25 GB disk),
in NYC3, with SSH key login only. As root:

```bash
apt update && apt install -y git make ufw unattended-upgrades software-properties-common
add-apt-repository -y ppa:deadsnakes/ppa && apt install -y python3.13 python3.13-venv
ufw allow OpenSSH && ufw --force enable
dpkg-reconfigure -f noninteractive unattended-upgrades

useradd --system --create-home --shell /usr/sbin/nologin capture
install -d -o capture -g capture -m 750 /var/lib/stonks-capture

git clone https://github.com/Velikolay/stonks-ai.git /opt/stonks-ai
git config --system --add safe.directory /opt/stonks-ai
python3.13 -m venv /opt/stonks-ai/venv
/opt/stonks-ai/venv/bin/pip install -r /opt/stonks-ai/deploy/capture/requirements.txt
```

The repository needs Python 3.13, and Ubuntu 24.04 ships 3.12, so the
commands above install 3.13 from the deadsnakes PPA. The checkout belongs
to root, and the `capture` user only reads it. The capture writes nothing
but its root, `/var/lib/stonks-capture`. Git refuses a repository another
user owns, so without the `safe.directory` line the capture could not read
its commit, and every part's manifest would name none.

Then write `/opt/stonks-ai/.env`, owned `root:capture`, mode `0640`. The
script reads it itself, so systemd and make need none of it:

```bash
ESTIMATES_CAPTURE_DIR=/var/lib/stonks-capture
CAPTURE_HOST=droplet-nyc3
EDGAR_IDENTITY="<name> <email>"        # SEC's fair-access rule; the weekly update reads SEC files
CAPTURE_S3_BUCKET=<bucket>
CAPTURE_S3_ENDPOINT=https://nyc3.digitaloceanspaces.com
AWS_ACCESS_KEY_ID=<the droplet's key>
AWS_SECRET_ACCESS_KEY=<its secret>
AWS_DEFAULT_REGION=us-east-1           # any name: Spaces signs with it and ignores it
CAPTURE_HEALTHCHECK_URL=https://hc-ping.com/<uuid>            # optional
CAPTURE_UNIVERSE_HEALTHCHECK_URL=https://hc-ping.com/<uuid>   # optional
```

Every command below runs as the `capture` user with the venv's binaries
first on `PATH`:

```bash
as_capture() { sudo -u capture env PATH=/opt/stonks-ai/venv/bin:/usr/bin:/bin make -C /opt/stonks-ai -s "$@"; }
```

### Before the timers

1. **Pull the bucket**, once the Mac has sent its files to it (section 3).
   The droplet's root then holds every night already captured, the live
   list and each listing's record. Without this pull, or with a bucket
   the Mac has not filled yet, the first runs would fetch every record
   again (300 a run), and the weekly update would start from the git file.

   ```bash
   as_capture estimates-capture-pull
   as_capture estimates-capture-verify DAYS=3 REMOTE=1
   ```

2. **Probe.** Yahoo may refuse a datacenter's address where it answers a
   home one. Ask for three listings, then check the answers:

   ```bash
   as_capture estimates-capture SYMBOLS=AAPL,TSM,SHOP RECORD_CAP=0
   ```

   All three answered `ok` means the host works. Exit status 3, or
   `error` lines about the crumb, mean Yahoo refuses the host. Then keep
   the Mac as the runner (docs/estimates.md, section 17).

### The timers

```bash
cp /opt/stonks-ai/deploy/capture/stonks-*.{service,timer} /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now stonks-capture.timer stonks-universe.timer
systemctl list-timers 'stonks-*'
```

A run's output goes to the journal (`journalctl -u stonks-capture --since
today`). Exit status 1 (the night is not complete yet) and 3 (throttled)
show the unit as failed. The next run of the timer resumes either.
`Persistent=true` runs a run the host was down for at boot.

**Only one host runs the weekly update.** Once the server's first update
has run, stop the Mac's:

```bash
launchctl bootout gui/$(id -u)/local.stonks-ai.estimates-universe
rm ~/Library/LaunchAgents/local.stonks-ai.estimates-universe.plist
```

Two hosts can each capture the same night. Their part names carry the
host, and a reader takes each listing's last `ok` line of the day. Run
both for the first two weeks, compare their coverage in `make
estimates-capture-verify`, then stop the Mac's capture agent.

### Updating

```bash
git -C /opt/stonks-ai pull --ff-only
/opt/stonks-ai/venv/bin/pip install -r /opt/stonks-ai/deploy/capture/requirements.txt
```

Pull only after a change is merged to main. A run already in progress
keeps the code it started with.

## 3. The Mac

The Mac's agents run from `~/Git/stonks-ai-capture-run`, a checkout of
main that no session edits, and read that checkout's own `.env`: the
script looks for it from the checkout it runs in, so a `.env` in another
checkout is never read. Once this is merged, update that checkout and
write its `.env` with the Mac's own key, the same bucket variables,
`EDGAR_IDENTITY` for the weekly update and `DATABASE_URL` for the pull
agent's backup:

```bash
git -C ~/Git/stonks-ai-capture-run pull --ff-only
cat >> ~/Git/stonks-ai-capture-run/.env <<'ENV'
EDGAR_IDENTITY="<name> <email>"
DATABASE_URL=postgresql://rag_user:rag_password@localhost:5432/rag_db
CAPTURE_S3_BUCKET=<bucket>
CAPTURE_S3_ENDPOINT=https://nyc3.digitaloceanspaces.com
AWS_ACCESS_KEY_ID=<the Mac's key>
AWS_SECRET_ACCESS_KEY=<its secret>
AWS_DEFAULT_REGION=us-east-1
ENV
```

Then install the three agents from that checkout. The capture agent
installed before sends nothing to the bucket, so it is replaced by the
one with `SYNC=1`. Last, send what the Mac has captured so far, before the
droplet pulls the bucket (section 2):

```bash
cd ~/Git/stonks-ai-capture-run
launchctl bootout gui/$(id -u)/local.stonks-ai.estimates-capture 2>/dev/null
make -s estimates-capture-schedule AGENT=capture > ~/Library/LaunchAgents/local.stonks-ai.estimates-capture.plist
make -s estimates-capture-schedule AGENT=universe > ~/Library/LaunchAgents/local.stonks-ai.estimates-universe.plist
make -s estimates-capture-schedule AGENT=pull > ~/Library/LaunchAgents/local.stonks-ai.estimates-capture-pull.plist
for name in estimates-capture estimates-universe estimates-capture-pull; do
  launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/local.stonks-ai.$name.plist
done
PATH=$PWD/venv/bin:/usr/local/bin:$PATH make -s estimates-capture-sync
```

On Sundays at 09:00, the pull agent pulls the server's files into
`~/.edgar/_capture`. It then dumps `raw.estimate_*` (`make
estimates-backup DEST=backups`) and sends the dumps the bucket lacks. The
import (`make estimates-import`, PR 3) reads the Mac's copy, so pull
before an import: `make estimates-capture-pull`.

## 4. Health checks

Optionally, set up two checks on healthchecks.io (or any URL that takes a
GET and a GET on `<url>/fail`):

| Check | Period | Grace | Pinged |
| --- | --- | --- | --- |
| capture | 1 day | 3 hours | When at least 95% of the listings are answered, at `/fail` when throttled |
| universe | 7 days | 1 day | After every update that finished, at `/fail` when throttled |

A missed ping emails you the same night. Without a check, a refused host
shows only in `make estimates-capture-verify`.
