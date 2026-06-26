import { pipeline } from 'node:stream/promises'
import { Transform } from 'node:stream'
import { DatabaseSync } from 'node:sqlite';
import { writeFile, readFile } from 'node:fs/promises'
import { ChangesFollower, CloudantV1 } from '@ibm-cloud/cloudant'

// Location of the SQLite database
const SQLITE_DATABASE="./couch.sqlite"

// The SQLite client
let sql

// The set of column names currently known to exist in the table.
// Populated from the first document and grown via ALTER TABLE as new keys appear.
const knownColumns = new Set()

// the size of batches written to SQLite
const BATCH_SIZE = 500

// the buffer of unwritten changes
const batch = []

// the last sequence token we know about
let lastSeq

// a Node.js stream transformer that takes a stream of individual
// changes and groups them into batches of BATCH_SIZE except the
// last batch which may be smaller.
// how long (ms) to wait for more items before flushing a partial batch
const BATCH_TIMEOUT_MS = 500

const batcher = new Transform({
  readableObjectMode: true,
  writableObjectMode: true,
  transform(obj, _, callback) {

    // skip Cloudant design documents
    if (obj.doc._id.startsWith('_design/')) {
      return callback()
    }

    // use id instead of _id and dump _rev
    obj.doc.id = obj.doc._id
    delete obj.doc._id
    delete obj.doc._rev

    // push the change into our batch array
    batch.push(obj)

    // reset the idle timer — if no new item arrives within BATCH_TIMEOUT_MS
    // we flush the partial batch rather than waiting for a full BATCH_SIZE
    clearTimeout(this._batchTimer)
    this._batchTimer = setTimeout(() => {
      if (batch.length > 0) {
        this.push(batch.splice(0))
      }
    }, BATCH_TIMEOUT_MS)

    // if we have at least a full batch, flush immediately
    if (batch.length >= BATCH_SIZE) {
      clearTimeout(this._batchTimer)
      this.push(batch.splice(0, BATCH_SIZE))
    }
    callback()
  },
  flush(callback) {
    // cancel any pending idle timer
    clearTimeout(this._batchTimer)
    // handle the any remaining buffered data
    if (batch.length > 0) {
      // send anything left as a final batch
      this.push(batch.splice(0))
    }
    callback()
  }
})

// Maps a JS value to a SQLite type name.
const sqliteType = (value) => {
  if (typeof value === 'boolean') return 'INTEGER'    // stored as 0/1
  if (typeof value === 'number') return Number.isInteger(value) ? 'INTEGER' : 'REAL'
  if (typeof value === 'string') return 'TEXT'
  return 'TEXT'  // objects, arrays, null → JSON string
}

// Serialises a value for binding into a prepared statement.
const toSqlValue = (value) => {
  if (value === null || value === undefined) return null
  if (typeof value === 'boolean') return value ? 1 : 0
  if (typeof value === 'object') return JSON.stringify(value)  // array or sub-object
  return value
}

// Ensures the table exists with at least the columns present in `doc`.
// Creates the table from scratch on the very first call, then issues
// ALTER TABLE ADD COLUMN for any keys not yet in knownColumns.
const ensureColumns = (doc) => {
  if (knownColumns.size === 0) {
    // First document — create the table using this doc's shape.
    const coldefs = Object.entries(doc)
      .map(([k, v]) => `"${k}" ${sqliteType(v)}`)
      .join(', ')
    sql.exec(`CREATE TABLE IF NOT EXISTS documents (${coldefs})`)
    for (const k of Object.keys(doc)) knownColumns.add(k)
  } else {
    // Subsequent documents — add any brand-new columns.
    for (const [k, v] of Object.entries(doc)) {
      if (!knownColumns.has(k)) {
        sql.exec(`ALTER TABLE documents ADD COLUMN "${k}" ${sqliteType(v)}`)
        knownColumns.add(k)
      }
    }
  }
}

// another stream transformer that expects batches of data.
// It processes the batch of data and calls 'callback' when
// its done. Any data it pushes to the next thing in pipeline
// must be text because the next thing is process.stdout!
const handler = new Transform({
  writableObjectMode: true,
  async transform(batch, _, callback) {
    // your custom code goes here
    if (batch.length > 0) {

      // Ensure the table schema covers every key in this batch
      for (const change of batch) {
        if (!change.doc._deleted) {
          ensureColumns(change.doc)
        }
      }

      const del = sql.prepare('DELETE FROM documents WHERE id = ?')

      // Wrap all writes in a single transaction for bulk performance
      // (node:sqlite has no .transaction() helper — use BEGIN/COMMIT directly)
      sql.exec('BEGIN')
      for (const change of batch) {
        if (change.doc._deleted) {
          del.run(change.doc.id)
        } else {
          // Build INSERT OR REPLACE dynamically from the doc's own keys
          const keys         = Object.keys(change.doc)
          const cols         = keys.map(k => `"${k}"`).join(', ')
          const placeholders = keys.map(() => '?').join(', ')
          const values       = keys.map(k => toSqlValue(change.doc[k]))
          sql.prepare(`INSERT OR REPLACE INTO documents (${cols}) VALUES (${placeholders})`)
             .run(...values)
        }
      }
      sql.exec('COMMIT')

      // write the lastSeq to a file
      lastSeq = batch[batch.length - 1].seq
      await saveLastSeq()
    }
    // do something with batch - an array of changes
    this.push(`process batch size ${batch.length} - ${lastSeq.slice(0, 20)}...\n`)
    callback()
  }
})

// calculate the filename where the state should be stored
const getStateFilename = () => {
  const db = process.env.CLOUDANT_DATABASE.replace(/[a-zA-Z0-9]/, '_')
  return `couchsqlite_state_${process.env.CLOUDANT_DATABASE}.json`
}

// save the lastSeq for this database to a local file
const saveLastSeq = async () => {
  const fname = getStateFilename()
  const obj = {
    lastSeq
  }
  await writeFile(fname, JSON.stringify(obj))
}

// load the lastSeq value for this database from local file
const loadLastSeq = async () => {
  try {
    const fname = getStateFilename()
    console.log('Loading lastSeq from', fname)
    const contents = await readFile(fname, { encoding: 'utf8' })
    const obj = JSON.parse(contents)
    return obj.lastSeq
  } catch (err) {
    console.log('No state file found, assuming "0"')
    return '0'
  }
}

// entry point
const main = async () => {

  // don't try anything unless we have a Cloudant database name
  if (!process.env.CLOUDANT_DATABASE) {
    console.error('Missing env variable CLOUDANT_DATABASE')
    process.exit(1)
  }

  // load any previous state
  lastSeq = await loadLastSeq()
  console.log('Starting changes feed from ', lastSeq.slice(0,20, '...'))

  // Create a SQLite Client: https://nodejs.org/api/sqlite.html
  sql = new DatabaseSync(SQLITE_DATABASE)

  // The table is created dynamically from the first document's shape — see ensureColumns().
  // If we're resuming a previous run the table already exists; read its columns into
  // knownColumns so we don't try to re-create or duplicate them.
  try {
    const rows = sql.prepare("PRAGMA table_info('documents')").all()
    for (const row of rows) knownColumns.add(row.name)
    if (knownColumns.size > 0) {
      console.log(`Resuming: found existing table with columns: ${[...knownColumns].join(', ')}`)
    }
  } catch {
    // table doesn't exist yet — ensureColumns() will create it on first document
  }

  // create a cloudant-node-sdk client - configuration via env variables
  const client = CloudantV1.newInstance({})
  client.enableRetries({ maxRetries: 5, maxRetryInterval: 20 })

  // create a Cloudant ChangesFollower, starting from the beginning of the
  // database's changes feed with the document body included.
  const changesParams = {
    db: process.env.CLOUDANT_DATABASE,
    since: lastSeq,
    includeDocs: true
  }
  const changesFollower = new ChangesFollower(client, changesParams)

  // start the changes feed - which generates a stream of changes
  const changesItemsStream = changesFollower.start()

   // create a simple pipeling
  // changes->batcher->handler->stdout
  pipeline(
    changesItemsStream,
    batcher,
    handler,
    process.stdout)
    .then(() => {
      console.log('Stopped')
    })
    .catch((err) => {
      console.log(err)
    })
}

main()
