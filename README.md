# couchsqlite

A simple data-warehousing tool that replicates documents from a Cloudant database into a local SQLite database, to take advantage of SQLite's querying capabilities without requiring any external infrastructure.

The `couchsqlite` application spools changes from Cloudant into SQLite, writing data in batches and can run indefinitely copying live changes as they arrive. If the process restarts, it will resume from where it left off in the changes feed.

## How it works

- The Cloudant [changes feed](https://cloud.ibm.com/docs/Cloudant?topic=Cloudant-databases#get-changes) is consumed using the [ChangesFollower](https://github.com/IBM/cloudant-node-sdk?tab=readme-ov-file#-using-the-changesFollower) from the IBM Cloudant Node.js SDK.
- Changes are grouped into batches of 100 and written to SQLite in a single transaction.
- The SQLite table schema is inferred automatically from the first document received. New columns are added via `ALTER TABLE` if later documents introduce new fields.
- Column types are mapped from JavaScript types: strings → `TEXT`, integers → `INTEGER`, floats → `REAL`, booleans → `INTEGER` (0/1), nested objects and arrays → `TEXT` (JSON-stringified).
- Documents are upserted using `INSERT OR REPLACE`, so re-running from an earlier sequence position is safe and idempotent.
- Deleted documents (`_deleted: true`) cause the corresponding row to be removed.
- Cloudant design documents (`_id` starting with `_design/`) are ignored.
- The last processed sequence token is saved to a local JSON file (`couchsqlite_state_<database>.json`) so the process can resume after a restart.

## Prerequisites

1. A Cloudant instance hosting a database.
2. Node.js v22.5.0 or later (requires the built-in `node:sqlite` module).
3. A machine capable of running `couchsqlite` that has network access to your Cloudant instance.

## Running

Set [environment variables](https://github.com/IBM/cloudant-node-sdk?tab=readme-ov-file#authentication-with-environment-variables) for Cloudant authentication and the database name, then start the process:

```sh
export CLOUDANT_URL="https://MYCLOUDANT.cloudant.com"
export CLOUDANT_APIKEY="MY_API_KEY"
export CLOUDANT_DATABASE="iot"
npm run start
```

The process will spool all documents from the `iot` database into a local `couch.sqlite` file and then wait for new changes to arrive. On restart it will resume from the last saved position.

## SQLite output

The SQLite database is written to `./couch.sqlite`. It contains a single table called `documents` whose schema is derived from your Cloudant documents. For example, given IoT documents like:

```json
{
  "_id": "abc123",
  "device_id": "A01",
  "type": "reading",
  "ts": "2024-01-01T00:00:00.000Z",
  "temperature": 21.4,
  "fuel": 87
}
```

The resulting table will look like:

| id | device_id | type | ts | temperature | fuel |
|---|---|---|---|---|---|
| abc123 | A01 | reading | 2024-01-01T00:00:00.000Z | 21.4 | 87 |

You can query it with any SQLite client:

```sh
sqlite3 couch.sqlite "SELECT COUNT(*) FROM documents;"
sqlite3 couch.sqlite "SELECT device_id, AVG(temperature) FROM documents GROUP BY device_id;"
```

## Generating sample data

The `sampledata/` directory contains a template and script to generate synthetic IoT data into Cloudant using [Datamaker](https://www.npmjs.com/package/datamaker) and [couchimport](https://www.npmjs.com/package/couchimport):

```sh
npm install -g datamaker couchimport
export COUCH_URL="https://MYUSER:MYPASSWORD@MYCLOUDANT.com"
export CLOUDANT_DATABASE="iot"
cd sampledata
./generate_data.sh
```

This will continuously write batches of 1200 documents every 2 seconds, which `couchsqlite` will pick up in real time.
