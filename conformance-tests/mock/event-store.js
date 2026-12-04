'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const { isDeepStrictEqual } = require('node:util');
const { eventTypes } = require('../industrial-events/fixtures.json');

function claimWriter(lock) {
  const claim = () => fs.writeFileSync(lock, String(process.pid), { flag: 'wx', mode: 0o600 });
  try { claim(); return; } catch (err) { if (err.code !== 'EEXIST') throw err; }

  // Serialize stale-lock recovery. A competing fresh writer may still win
  // the exclusive create below, but a second reclaimer cannot unlink it.
  const recovery = lock + '.recovery';
  const busy = () => new Error('Event store already locked: ' + lock);
  try { fs.writeFileSync(recovery, String(process.pid), { flag: 'wx', mode: 0o600 }); }
  catch (err) { if (err.code === 'EEXIST') throw busy(); throw err; }
  try {
    let pid;
    try { pid = Number(fs.readFileSync(lock, 'utf8')); }
    catch (err) { if (err.code !== 'ENOENT') throw err; }
    if (pid !== undefined) {
      if (!Number.isSafeInteger(pid) || pid < 1) throw busy();
      let alive = true;
      try { process.kill(pid, 0); }
      catch (err) { if (err.code !== 'ESRCH') throw err; alive = false; }
      if (alive) throw busy();
      fs.unlinkSync(lock);
    }
    claim();
  } finally { fs.unlinkSync(recovery); }
}

// Small single-writer fixture store. A request changes a private copy and only
// makes it visible after the replacement file has been flushed and installed.
function openStore(filename) {
  const file = path.resolve(filename);
  const dir = path.dirname(file);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  const lock = file + '.lock';
  claimWriter(lock);
  let state;
  let healthy = true;
  let closed = false;
  function close() {
    if (closed) return;
    closed = true;
    process.removeListener('exit', close);
    fs.unlinkSync(lock);
  }
  process.once('exit', close);
  function save(next) {
    const temp = file + '.' + randomUUID() + '.tmp';
    const fd = fs.openSync(temp, 'wx', 0o600);
    try {
      try {
        fs.writeFileSync(fd, JSON.stringify(next));
        fs.fsyncSync(fd);
      } finally { fs.closeSync(fd); }
      fs.renameSync(temp, file);
      // Windows does not allow opening directories for fsync.
      if (process.platform !== 'win32') {
        const directory = fs.openSync(dir, 'r');
        try { fs.fsyncSync(directory); } finally { fs.closeSync(directory); }
      }
      state = next;
    } catch (err) {
      healthy = false; // A rename may already be durable. Require a reopen.
      fs.rmSync(temp, { force: true });
      throw err;
    }
  }
  try {
    if (fs.existsSync(file)) {
      state = JSON.parse(fs.readFileSync(file, 'utf8'));
      if (state.format !== 1 || !Array.isArray(state.events) || !Array.isArray(state.subscriptions) ||
          !Array.isArray(state.cursors) || !isDeepStrictEqual(state.eventTypes, eventTypes)) {
        throw new Error('Incompatible mock event store or schema revisions: ' + file);
      }
    } else {
      save({ format: 1, eventTypes, events: [], subscriptions: [], cursors: [] });
    }
  } catch (err) { close(); throw err; }
  return {
    close,
    get state() {
      if (!healthy || closed) throw new Error('Event store must be reopened');
      return state;
    },
    transaction(work) {
      const next = structuredClone(this.state);
      const result = work(next);
      if (!isDeepStrictEqual(next, state)) save(next);
      return result;
    }
  };
}

module.exports = { openStore };
