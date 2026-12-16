# Running lilswarmsync as a systemd service

`lilswarmsync` manages its own background daemon via `start`/`stop`, but running
it under systemd instead gets you automatic restarts, boot-time startup, and
`journalctl` logging. The units here use `lilswarmsync watch` (foreground) as
`ExecStart`, since `start` forks into the background and would leave systemd
unable to track the process.

## Single folder

Use `lilswarmsync.service`:

1. Edit `User=` and the `ExecStart` folder path.
2. Install and enable it:

   ```bash
   sudo cp lilswarmsync.service /etc/systemd/system/lilswarmsync.service
   sudo systemctl daemon-reload
   sudo systemctl enable --now lilswarmsync
   ```

## Multiple folders (named instances)

To sync more than one folder, use the template unit `lilswarmsync@.service` and
run one instance per folder, identified by the `%i` instance name.

1. Edit `User=` in `lilswarmsync@.service`, then install it:

   ```bash
   sudo cp lilswarmsync@.service /etc/systemd/system/lilswarmsync@.service
   ```

2. For each folder, create a config file under `/etc/lilswarmsync/<name>.conf`
   (see `photos.conf.example`):

   ```bash
   sudo mkdir -p /etc/lilswarmsync
   sudo install -m 0644 photos.conf.example /etc/lilswarmsync/photos.conf
   # edit /etc/lilswarmsync/photos.conf to point LILSWARMSYNC_FOLDER at the real path
   ```

3. Enable and start each named instance — the part after `@` (e.g. `photos`)
   selects which `.conf` file is loaded and becomes the instance name for
   `systemctl`/`journalctl`:

   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now lilswarmsync@photos
   sudo systemctl enable --now lilswarmsync@docs
   ```

4. Check status and logs per instance:

   ```bash
   systemctl status lilswarmsync@photos
   journalctl -u lilswarmsync@photos -f
   ```

5. Stop or disable a single instance without affecting the others:

   ```bash
   sudo systemctl stop lilswarmsync@photos
   sudo systemctl disable lilswarmsync@photos
   ```

Pass any extra flags (`--name`, `--poll`, `--interval-ms`,
`--announce-interval-secs`, `--port`) directly in `ExecStart`, or add them to
the per-instance `.conf` file and reference them the same way as
`${LILSWARMSYNC_FOLDER}`.

Each instance needs its own RPC listen port. By default lilswarmsync picks a free
port on first run and persists it in `<folder>/.lil/port`, so instances do
not collide. To pin ports explicitly (e.g. for firewall rules), give each
instance its own `--port`:

```bash
LILSWARMSYNC_FOLDER=/home/youruser/photos
LILSWARMSYNC_OPTS=--port 7421
```

and use `ExecStart=/usr/local/bin/lilswarmsync watch ${LILSWARMSYNC_FOLDER} $LILSWARMSYNC_OPTS`.
