const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const script = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8').match(/<script>([\s\S]*?)<\/script>/)[1];

function loadPage() {
  const sockets = [];
  const log = {
    children: [],
    appendChild(line) { this.children.push(line); },
    get childElementCount() { return this.children.length; },
    get firstElementChild() { return this.children[0]; },
  };
  const elements = { uid: { value: 'alice' }, log, ts: { value: '' }, sig: { value: '' } };
  class WebSocket {
    static OPEN = 1;
    readyState = WebSocket.OPEN;
    sent = [];
    constructor() { sockets.push(this); }
    close() { this.readyState = 3; }
    send(packet) { this.sent.push(JSON.parse(packet)); }
    receive(packet) { this.onmessage({ data: JSON.stringify(packet) }); }
  }
  const page = vm.createContext({
    WebSocket, URLSearchParams,
    location: { protocol: 'http:', host: 'localhost:8081' },
    document: {
      getElementById: (id) => elements[id],
      createElement: () => ({ remove() { log.children.splice(log.children.indexOf(this), 1); } }),
    },
  });
  vm.runInContext(script, page);
  return { page, elements, sockets };
}

test('sync advances only through history for the current connection and UID', () => {
  const { page, elements, sockets } = loadPage();
  page.connect();
  sockets[0].receive({ type: 'chat', history: true, seq: 4 });
  sockets[0].receive({ type: 'ack', seq: 90 });
  sockets[0].receive({ type: 'chat', seq: 100 });
  page.syncOffline();
  assert.equal(sockets[0].sent[0].last_seq, 4);

  page.connect();
  page.syncOffline();
  assert.equal(sockets[1].sent[0].last_seq, 4);

  elements.uid.value = 'bob';
  page.connect();
  sockets[1].receive({ type: 'chat', history: true, seq: 60 });
  page.syncOffline();
  assert.equal(sockets[2].sent[0].last_seq, 0);
});

test('the log retains the most recent 500 entries', () => {
  const { page, elements } = loadPage();
  for (let i = 0; i <= 500; i++) page.appendLog('entry ' + i);
  assert.equal(elements.log.children.length, 500);
  assert.match(elements.log.children[0].textContent, /entry 1$/);
  assert.match(elements.log.children.at(-1).textContent, /entry 500$/);
});
