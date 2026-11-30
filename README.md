# NASA HTTP Log Analytics

Run the July and August 1995 NASA HTTP logs through **MongoDB, Hadoop MapReduce, Apache Pig, or Apache Hive**. Each run selects one method, executes the same three queries, and writes its results, batch counts, and stage timings to a shared MySQL database. Use the browser dashboard to launch runs, inspect charts, export CSVs, and compare saved results.

**Already set up on this machine?** Use [Restart the existing WSL services](#restart-the-existing-wsl-services). For a new installation, use [First-time setup](#first-time-setup).

## Workspace

| Folder | Role |
| --- | --- |
| [Mongodb/](Mongodb/README.md) | Shared CLI, MongoDB runner, MySQL schema and loader, reference oracle |
| [Mapreduce/](Mapreduce/README.md) | Hadoop HDFS and YARN startup and the Java MapReduce runner |
| [Pig/](Pig/README.md) | Pig Latin runner and Docker image definition |
| [Hive/](Hive/README.md) | HiveServer2 startup, Hive runner, and HiveQL |
| [ui/](ui/README.md) | React dashboard and local FastAPI worker |

## First-time setup

Use Ubuntu WSL2 for the Python API and backend commands. Keep the folders above under the same workspace root. The shared CLI lives in `Mongodb/`. You need Python 3.10 or newer, Node.js 22.12 or newer, and several GiB of free disk space for the backend binaries, Pig image, and staged logs.

### 1. Install the Python packages and build the UI

From the workspace root in WSL, run:

```bash
python3 -m venv ~/.local/share/nasa-dashboard/venv
source ~/.local/share/nasa-dashboard/venv/bin/activate
python -m pip install -r Mongodb/requirements.txt -r ui/requirements.txt \
  -e Hive -e Pig -e Mapreduce/MapReduce
test -f Mongodb/.env || cp Mongodb/.env.example Mongodb/.env
```

From the workspace root in a terminal with Node and npm, build the frontend:

```bash
cd ui/frontend
npm ci
npm run build
```

In Windows PowerShell, use `npm.cmd ci` and `npm.cmd run build` if PowerShell blocks the npm script shim.

### 2. Put MySQL online

For a fresh Ubuntu installation, install and start MySQL inside WSL:

```bash
sudo apt update
sudo apt install mysql-server
sudo systemctl start mysql
sudo systemctl status mysql --no-pager
```

Open the MySQL admin prompt with `sudo mysql` for a socket-authenticated Ubuntu installation. If your administrator account uses a password, log in with `mysql -u root -p`. [Ubuntu MySQL setup](https://ubuntu.com/server/docs/how-to/databases/install-mysql/)

Create a project database and an account for the dashboard. Choose your own password. If you already have a working account for this database, use its settings.

```sql
CREATE DATABASE IF NOT EXISTS nasa_etl CHARACTER SET utf8mb4;
CREATE USER 'nasa_dashboard'@'127.0.0.1' IDENTIFIED BY 'replace-with-your-own-password';
GRANT ALL PRIVILEGES ON nasa_etl.* TO 'nasa_dashboard'@'127.0.0.1';
EXIT;
```

Update the MySQL entries in `Mongodb/.env`. Standard Ubuntu MySQL uses port **3306**. The existing dedicated dashboard database on this machine uses **3307**. Set the port to the instance you intend to use.

```dotenv
MYSQL_HOST=127.0.0.1
MYSQL_PORT=3306
MYSQL_DB=nasa_etl
MYSQL_USER=nasa_dashboard
MYSQL_PASSWORD=replace-with-your-own-password
```

Use the password you chose in MySQL and keep `Mongodb/.env` local. Test the connection from the same WSL distribution that runs the API:

```bash
mysql --protocol=TCP -h 127.0.0.1 -P 3306 -u nasa_dashboard -p nasa_etl \
  -e 'SELECT 1 AS connected'
```

Use `-P 3307` for the dedicated instance. A successful first pipeline run creates the reporting tables if needed. The dashboard uses one MySQL database for all four methods. [Reporting schema](Mongodb/schema/create_schema.sql)

### 3. Start the four backend services

Run these from Ubuntu WSL. Keep HiveServer2 and Hadoop in separate terminals so you can inspect their startup output.

#### MongoDB

On a fresh installation of MongoDB Community Server, start the service and confirm it accepts connections:

```bash
sudo systemctl start mongod
mongosh --quiet 'mongodb://127.0.0.1:27017' --eval 'db.adminCommand({ ping: 1 })'
```

Set `MONGO_URI` and `MONGO_DB` in `Mongodb/.env` to match your local instance. [MongoDB Ubuntu installation](https://www.mongodb.com/docs/manual/tutorial/install-mongodb-on-ubuntu/)

#### MapReduce

Install **Hadoop 3.4.3** and **JDK 8**. From the workspace root in its own WSL terminal, set the paths to your installations:

```bash
export HADOOP_HOME=/path/to/hadoop-3.4.3
export JAVA_HOME=/path/to/jdk8
bash Mapreduce/MapReduce/start_hadoop.sh
```

Wait for **HDFS and YARN are up**. The script starts a local NameNode, DataNode, ResourceManager, and NodeManager. It prints the path to its generated `env.sh`. The API needs that file through `MR_ENV_SCRIPT` when you use a custom Hadoop state directory. [MapReduce setup](Mapreduce/README.md)

#### Pig

Start a Docker engine that is reachable from Ubuntu WSL and confirm `docker info` works there. For Docker Desktop, enable Linux containers and WSL integration for the Ubuntu distribution. [Docker Desktop WSL integration](https://docs.docker.com/desktop/features/wsl/)

From the workspace root in WSL, build the pinned Pig image. The Dockerfile verifies the archive checksum.

```bash
PIG_DIST="$HOME/.cache/nasa-dashboard/pig-dist"
mkdir -p "$PIG_DIST"
curl -fL -o "$PIG_DIST/pig-0.18.0.tar.gz" \
  https://downloads.apache.org/pig/pig-0.18.0/pig-0.18.0.tar.gz
docker build --network=none --build-context "pig_dist=$PIG_DIST" \
  -t nasa-apache-pig:0.18.0 Pig/nasa_pig
docker run --rm --network none nasa-apache-pig:0.18.0 pig -version
```

If the archive has moved, use the release link in the add-on guide. [Pig setup](Pig/README.md)

#### Hive

Install **Hive 4.1.0** and **JDK 17**, and use the Hadoop installation from the MapReduce step. From the workspace root in a separate WSL terminal:

```bash
export HADOOP_HOME=/path/to/hadoop-3.4.3
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HIVE_HOME=/path/to/apache-hive-4.1.0-bin
bash Hive/start_local.sh
```

The script starts HiveServer2 on `127.0.0.1:10000`. Keep `HIVE_HOST` and `HIVE_PORT` in `Mongodb/.env` aligned with the service. [Hive download, checksum, and setup](Hive/README.md)

### 4. Start the dashboard

From the workspace root in a new WSL terminal, activate the environment and start the API. If you configured a custom Hadoop state directory, export `MR_ENV_SCRIPT` to the `env.sh` printed during Hadoop startup. If Pig uses a custom Docker socket, export its `DOCKER_HOST` in this terminal as well.

```bash
source ~/.local/share/nasa-dashboard/venv/bin/activate
export NASA_UI_STATE="$HOME/.local/share/nasa-dashboard/jobs.sqlite"
export MR_WSL_DISTRO=
python -m uvicorn ui.server.app:app --host 127.0.0.1 --port 8000
```

Keep that terminal open and go to [NASA Log Analytics](http://127.0.0.1:8000/). Continue with [Verify and run a pipeline](#verify-and-run-a-pipeline).

## Restart the existing WSL services

Use this section on the machine where the runtimes and dedicated database were already provisioned under `~/.local/share/nasa-dashboard/`. Open Ubuntu WSL, go to the workspace root, and set the runtime path in each terminal used below:

```bash
export NASA_RUNTIME="$HOME/.local/share/nasa-dashboard"
```

### MySQL and MongoDB

Run these commands when the corresponding services are stopped. The MySQL command starts the existing dashboard data directory and account on port 3307. It reuses the settings already in `Mongodb/.env`.

```bash
DB="$NASA_RUNTIME/mysql-local"
if ! mysqladmin --defaults-extra-file="$DB/mysql-admin.cnf" ping --silent; then
  /usr/sbin/mysqld --no-defaults --daemonize --bind-address=127.0.0.1 --port=3307 \
    --datadir="$DB/data" --log-error="$DB/mysql.log" \
    --socket="$DB/mysql.sock" --pid-file="$DB/mysql.pid" \
    --innodb-buffer-pool-size=128M --mysqlx=OFF --secure-file-priv=NULL --skip-log-bin
fi

MONGO="$NASA_RUNTIME/mongo-local"
if ! ss -H -ltn 'sport = :27017' | grep -q .; then
  "$MONGO/runtime/bin/mongod" --fork --bind_ip 127.0.0.1 --port 27017 \
    --dbpath "$MONGO/data" --logpath "$MONGO/mongo.log" \
    --pidfilepath "$MONGO/mongo.pid" --wiredTigerCacheSizeGB 0.30
fi
```

### Hadoop, Hive, and Docker

Start Hadoop in its own terminal from the workspace root:

```bash
HADOOP_HOME=/usr/local/hadoop JAVA_HOME="$NASA_RUNTIME/jdk8" \
  MR_STATE_DIR="$NASA_RUNTIME/mapreduce-state" MR_YARN_MEMORY_MB=3072 \
  HADOOP_HEAPSIZE_MAX=480 HDFS_NAMENODE_OPTS=-Xmx384m HDFS_DATANODE_OPTS=-Xmx256m \
  YARN_RESOURCEMANAGER_OPTS=-Xmx384m YARN_NODEMANAGER_OPTS=-Xmx384m \
  bash Mapreduce/MapReduce/start_hadoop.sh
```

Start Hive in its own terminal from the workspace root:

```bash
HADOOP_HOME=/usr/local/hadoop JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
  HIVE_HOME="$NASA_RUNTIME/hive-runtime" HIVE_STATE_DIR="$NASA_RUNTIME/hive-state" \
  HADOOP_HEAPSIZE_MAX=1500 bash Hive/start_local.sh
```

Start the dedicated Pig Docker engine in another WSL terminal when its socket is offline. Enter your Ubuntu password if `sudo` prompts. The engine reuses the existing Pig image.

```bash
sudo env "PATH=$NASA_RUNTIME/docker-engine:$PATH" "$NASA_RUNTIME/docker-engine/dockerd" \
  --host "unix://$NASA_RUNTIME/docker.sock" --group "$(id -g)" \
  --data-root "$NASA_RUNTIME/docker-data" --exec-root "$NASA_RUNTIME/docker-exec" \
  --pidfile "$NASA_RUNTIME/docker.pid" --iptables=false --ip6tables=false \
  --bridge=none --ip-forward=false --storage-driver=overlay2
```

### Reopen the API with all runtimes

From the workspace root in a separate WSL terminal, use the same job database and point the API at Hadoop and the dedicated Docker socket:

```bash
source "$NASA_RUNTIME/venv/bin/activate"
export NASA_UI_STATE="$NASA_RUNTIME/jobs.sqlite"
export MR_ENV_SCRIPT="$NASA_RUNTIME/mapreduce-state/env.sh"
export MR_WSL_DISTRO=
export PATH="$NASA_RUNTIME/docker-engine:$PATH"
export DOCKER_HOST="unix://$NASA_RUNTIME/docker.sock"
export DOCKER_CONFIG="$NASA_RUNTIME/docker-cli"
python -m uvicorn ui.server.app:app --host 127.0.0.1 --port 8000
```

If the API is already running with these settings, use **Check services again** in the dashboard or reload the page. If you need to restart the API, let any active pipeline finish first.

## Verify and run a pipeline

From WSL, check the dashboard's API:

```bash
curl -fsS http://127.0.0.1:8000/api/health
curl -fsS http://127.0.0.1:8000/api/pipelines | python3 -m json.tool
curl -fsS http://127.0.0.1:8000/api/datasets | python3 -m json.tool
```

Look for `"mysql": "ready"`, `"state": "ready"` for all four methods, and `"available": true` for the dataset you want. Then open [the dashboard](http://127.0.0.1:8000/), select a method, choose **Quick test fixture**, and click **Run pipeline**. Expect **106 records**, **10 malformed**, and **11 batches** at batch size 10. Open the completed run from **History** and compare saved runs on **Compare**.

To use the same pipelines from the terminal, activate the same WSL environment and export the same Hadoop and Docker settings as the API. From `Mongodb/`, run:

```bash
python main.py --list-pipelines
python main.py --pipeline hive --batch-size 10 --files tests/fixtures/edge_cases.log
read -r -p "Run ID: " run_id
python scripts/compare_results.py --run-id "$run_id" --files tests/fixtures/edge_cases.log
python reporting/cli_report.py --run-id "$run_id" --batches
python reporting/cli_report.py --compare
```

The other values for `--pipeline` are `mongodb`, `mapreduce`, and `pig`. To run the full dataset, place both official archives in `Mongodb/`, choose **NASA July + August**, and use batch size **50,000**. For the CLI, omit `--files` to use the official archives. [NASA HTTP dataset](https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html) · [July archive](https://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz) · [August archive](https://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz)

### Troubleshooting

| Symptom | Check |
| --- | --- |
| MySQL offline | Run the TCP login test against the port in `Mongodb/.env`. Check the database name, account, password, and whether the endpoint is reachable from WSL. |
| MapReduce unavailable | Check that the startup terminal finished setting up HDFS and YARN. Set `MR_ENV_SCRIPT` to the actual generated `env.sh`. |
| Pig unavailable | In the API terminal, check `docker info` and `docker image inspect nasa-apache-pig:0.18.0`. Check the socket and image in that same shell. |
| Hive unavailable | Check the HiveServer2 terminal, port 10000, and staging path settings. |
| MongoDB unavailable | Check that MongoDB is listening on the host and port in `MONGO_URI` from inside WSL. |
| Run pipeline disabled | Check MySQL, the selected backend, dataset availability, and batch size. If a run is active, wait for it to finish. |
| Dashboard page unavailable | Build `ui/frontend` and check that Uvicorn is running on port 8000. |

## Verified output

All four methods passed the fixture and full-data comparisons using one MySQL database. At batch size 50,000, each full run processed **3,461,613 records**, reported **1 malformed line**, produced **70 batches**, and returned result hash `4894698529`. The saved runtimes are individual integration measurements. [Verification report](Mongodb/results/integrated-verification.md) · [Reference output](Mongodb/results/integrated-reference-checks.txt) · [Implementation plan](implementation_plan.md) · [UI plan](plan.md)
