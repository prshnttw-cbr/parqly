# Parqly

A small DuckDB + Flask page for querying a parquet file with SQL. The file is exposed as the view `data`:

```sql
SELECT * FROM data LIMIT 10;
```

## Choosing the file

- **Set file**: type a path on the server (absolute, or relative to this folder). Files uploaded earlier are suggested as you type.
- **Upload…**: pick a `.parquet` file from your computer, or drop one anywhere on the page. It is checked with DuckDB,
  saved to `uploads/` (`upload_dir` in `config.json`), and made the current file. An upload with the same name replaces the earlier one.
  The size limit is `max_upload_mb` (default 4096).

The chosen file is saved in `config.json`, so it is shared by everyone using the same server.

## Editor and notebook

Switch between the two with the **Editor / Notebook** buttons above the editor.

- **Editor**: one SQL box. Ctrl+Enter runs the selection or the statement at the cursor; Ctrl+Shift+Enter runs everything.
  **Save query** stores the selection (or the whole box) under a name.
- **Notebook**: Jupyter-style cells, each with its own output.
  Shift+Enter runs a cell and moves to the next, Ctrl+Enter runs it in place, Alt+Enter runs it and adds a cell below.
  All cells of a notebook share one DuckDB session, so a table made with `CREATE TABLE` in one cell can be used in later ones.
  **Restart session** drops that state; **Run all** runs every cell from the top and stops at the first error.
  Sessions unused for `session_idle_min` (default 120) are dropped; after that, or after a server restart, use Run all to rebuild.

Notebooks save automatically, with each cell's SQL and its last output (all fetched rows). **Save** (Ctrl+S) saves at once,
**Save as…** makes a named copy, **Export** downloads the notebook as a `.parqly.json` file (with outputs) or a `.sql` script,
and **Import…** opens either kind of file as a new notebook. Saved notebooks and queries are
in the sidebar's **Saved** tab; **History** lists recent queries from both modes. All of this lives in a SQLite file,
`parqly.db` (`db_path` in `config.json`), shared by everyone using the server. Back it up if the notebooks matter.

## Running locally

```bash
./run.sh            # http://<VM-IP>:5055 (listens on all interfaces)
```

## Hosting on a VM

```bash
# copy the folder to the VM, e.g. /opt/parqly, then:
PARQLY_PASSWORD='a-long-password' ./run.sh   # then open http://<VM-IP>:5055 from another machine
```

| Env var | Default | Meaning |
|---|---|---|
| `HOST` | `0.0.0.0` | All interfaces (reachable on the network); `127.0.0.1` for this machine only |
| `PORT` | `5055` | |
| `PARQLY_USER` | `admin` | Login name |
| `PARQLY_PASSWORD` | *(empty)* | When set, every request needs HTTP basic auth |
| `THREADS` | `8` | Server worker threads |

It is served with [waitress](https://docs.pylonsproject.org/projects/waitress/), a production WSGI server.

To keep it running across reboots, use the systemd unit in `parqly.service` (instructions at the top of that file).
Open the port in the firewall, e.g. `sudo firewall-cmd --add-port=5055/tcp --permanent && sudo firewall-cmd --reload`
(or `sudo ufw allow 5055/tcp`), and in the cloud provider's security group if there is one.

**Security:** the SQL box runs any DuckDB statement as the user running the service, so it can read
(and with `COPY … TO`, write) any file that user can reach. Always set `PARQLY_PASSWORD` when the port is reachable from
other machines, run the service as a dedicated low-privilege user, and preferably keep it on a private network or VPN.
Basic auth sends the password with every request, so put it behind HTTPS (e.g. a Caddy or nginx reverse proxy) if it crosses the internet.
With nginx, raise `client_max_body_size` so large uploads get through.

---

Made by Prashant Tiwari.
