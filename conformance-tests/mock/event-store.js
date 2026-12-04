'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const { isDeepStrictEqual } = require('node:util');
const { eventTypes } = require('../industrial-events/fixtures.json');

// Small single-writer fixture store. A request changes a private copy and only
// makes it visible after the replacement file has been flushed and installed.
function openStore(filename) {
  const file = path.resolve(filename);
  const dir = path.dirname(file);
  fs.mkdirSync(dir, { recursive: true });
  const lock = file + '.lock';
  try {
    fs.writeFileSync(lock, String(process.pid), { flag: 'wx', mode: 0o600 });
  } catch (err) {
    if (err.code !== 'EEXIST') throw err;
    throw new Error('Event store already locked: ' + lock + '. Verify the previous mock has stopped before recovering its lock.');
  }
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
