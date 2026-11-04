const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {resolve} = require('node:path');
const {test} = require('node:test');
const vm = require('node:vm');

const source = readFileSync(resolve(__dirname, '../app/static/newsletter-verification.js'), 'utf8');
const flush = () => new Promise(resolve => setImmediate(resolve));

function setup({enabled = true} = {}) {
  const scripts = [];
  const widgets = [];
  const removed = [];
  const timers = new Map();
  const listeners = {};
  const container = {dataset: {sitekey: 'test-site'}, hidden: true};
  const window = {};
  let timerId = 0;
  vm.runInNewContext(source, {
    window, DOMException, Date,
    setTimeout(callback, delay) {
      timers.set(++timerId, {callback, delay});
      return timerId;
    },
    clearTimeout(id) { timers.delete(id); },
    document: {
      createElement() { return {remove() { this.removed = true; }}; },
      head: {appendChild(script) { scripts.push(script); }},
    },
  });
  const form = {
    querySelector() { return enabled ? container : null; },
    addEventListener(name, callback) { listeners[name] = callback; },
  };
  const verification = window.PabulibNewsletterVerification(form);
  return {
    verification, scripts, widgets, removed, timers, container,
    focus() { listeners.focusin({target: {matches() { return true; }}}); },
    load() {
      window.turnstile = {
        render(_container, options) { widgets.push(options); return String(widgets.length); },
        remove(id) { removed.push(id); },
      };
      window.pabulibTurnstileReady();
    },
  };
}

test('loads only after engagement, shares one challenge, and waits for a verified token', async () => {
  const state = setup();
  assert.equal(state.scripts.length, 0);
  assert.equal(state.widgets.length, 0);
  state.focus();
  state.focus();
  const pending = state.verification.getToken();
  let finished = false;
  pending.then(() => { finished = true; });
  assert.equal(state.scripts.length, 1);
  assert.match(state.scripts[0].src, /render=explicit/);
  state.load();
  await flush();
  assert.equal(state.widgets.length, 1);
  assert.equal(finished, false);
  state.widgets[0].callback('verified-token');
  assert.equal(await pending, 'verified-token');
  assert.equal(state.container.hidden, true);
  state.verification.reset();
  assert.deepEqual(state.removed, ['1']);
  assert.equal(state.widgets.length, 1, 'reset must not launch a new challenge');
});

test('dismissal during loading cancels submission and prevents a late widget', async () => {
  const state = setup();
  const pending = state.verification.getToken();
  const rejected = assert.rejects(pending, {name: 'AbortError'});
  state.verification.reset();
  state.load();
  await rejected;
  await flush();
  assert.equal(state.widgets.length, 0);
});

test('an API load failure blocks submission and permits a fresh retry', async () => {
  const state = setup();
  const rejected = assert.rejects(state.verification.getToken(), /Could not load/);
  state.scripts[0].onerror();
  await rejected;
  const retry = state.verification.getToken();
  assert.equal(state.scripts.length, 2);
  state.load();
  await flush();
  state.widgets[0].callback('retry-token');
  assert.equal(await retry, 'retry-token');
  state.verification.reset();
});

for (const callback of ['error-callback', 'timeout-callback', 'unsupported-callback']) {
  test(`${callback} blocks submission and old callbacks cannot verify a retry`, async () => {
    const state = setup();
    const rejected = assert.rejects(state.verification.getToken());
    state.load();
    await flush();
    state.widgets[0][callback]();
    await rejected;
    const retry = state.verification.getToken();
    let finished = false;
    retry.then(() => { finished = true; });
    await flush();
    state.widgets[0].callback('stale-token');
    await flush();
    assert.equal(finished, false);
    state.widgets[1].callback('fresh-token');
    assert.equal(await retry, 'fresh-token');
    state.verification.reset();
  });
}

test('expired or consumed tokens require a new challenge without an automatic popup', async () => {
  const state = setup();
  const initial = state.verification.getToken();
  state.load();
  await flush();
  state.widgets[0].callback('old-token');
  assert.equal(await initial, 'old-token');
  state.widgets[0]['expired-callback']();
  await flush();
  assert.equal(state.widgets.length, 1);
  const retry = state.verification.getToken();
  await flush();
  state.widgets[1].callback('new-token');
  assert.equal(await retry, 'new-token');
  state.verification.reset();
});

test('a stalled verification releases the submit button with an error', async () => {
  const state = setup();
  const rejected = assert.rejects(state.verification.getToken(), /timed out/);
  state.load();
  await flush();
  [...state.timers.values()].find(timer => timer.delay === 120000).callback();
  await rejected;
  assert.equal(state.container.hidden, true);
});

test('an unconfigured form does not load Cloudflare', async () => {
  const state = setup({enabled: false});
  assert.equal(await state.verification.getToken(), '');
  assert.equal(state.scripts.length, 0);
});
