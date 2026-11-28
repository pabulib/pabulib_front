const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {resolve} = require('node:path');
const {test} = require('node:test');
const vm = require('node:vm');

const source = readFileSync(resolve(__dirname, '../app/static/newsletter-compose.js'), 'utf8');
const flush = () => new Promise(resolve => setImmediate(resolve));

function element(name, value = '') {
  const listeners = {};
  return {
    name, value, disabled: false, checked: false, textContent: '', className: '',
    addEventListener(event, callback) { listeners[event] = callback; },
    emit(event, data = {}) { return listeners[event]?.(data); },
    click() { if (!this.disabled) return listeners.click?.(); },
  };
}

function setup(testConfigured = '1') {
  const ids = {};
  for (const id of ['testNewsletterBtn', 'approveNewsletterTestBtn', 'sendNewsletterBtn',
    'newsletterTestStatus', 'newsletterComposeStatus', 'newsletterRecipientCount', 'newsletterRecipientSelectAll']) {
    ids[id] = element('');
  }
  ids.sendNewsletterBtn.value = 'send';
  const fields = ['subject', 'preheader', 'greeting_template', 'body_markdown', 'source_blog_slug']
    .map(name => element(name, `edited ${name}`));
  const recipients = [element('recipient_ids', '1'), element('recipient_ids', '2')];
  const controls = [...fields, ...recipients, ...Object.values(ids)];
  fields.forEach(field => { controls[field.name] = field; });
  const form = element('');
  Object.assign(form, {
    elements: controls, action: {namedButtons: true}, dataset: {testUrl: '/admin/newsletter/test', testConfigured},
    getAttribute: name => name === 'action' ? '/admin/newsletter' : null,
    reportValidity: () => true, querySelectorAll: () => recipients,
  });
  ids.newsletterComposeForm = form;
  const calls = [], confirms = [];
  const state = {ids, fields: controls, recipients, form, calls, confirms, confirmResult: true};
  class FormData {
    constructor() {
      this.values = new Map(fields.map(field => [field.name, [field.value]]));
      this.values.set('recipient_ids', recipients.filter(box => box.checked).map(box => box.value));
    }
    set(name, value) { this.values.set(name, [value]); }
    get(name) { return this.values.get(name)?.[0]; }
    getAll(name) { return this.values.get(name) || []; }
  }
  vm.runInNewContext(source, {
    FormData,
    document: {
      getElementById: id => ids[id],
      addEventListener(_event, callback) { callback(); },
    },
    window: {confirm(message) { confirms.push(message); return state.confirmResult; }},
    async fetch(url, options) {
      calls.push({url, ...options});
      if (state.fetchResult) return state.fetchResult(url, options);
      const data = url.endsWith('/test')
        ? {ok: true, message: 'Test sent', test_token: 'test-proof'}
        : {ok: true, message: 'Saved or sent', delivery_finished: options.body.get('action') === 'send'};
      return {ok: true, json: async () => data};
    },
  });
  state.submit = (submitter = ids.sendNewsletterBtn) => form.emit('submit', {submitter, preventDefault() {}});
  state.selectAll = () => {
    ids.newsletterRecipientSelectAll.checked = true;
    ids.newsletterRecipientSelectAll.emit('change');
  };
  return state;
}

test('test, approval, recipient confirmation and delivery preserve the open editor', async () => {
  const s = setup();
  const original = s.fields.body_markdown.value;
  assert.equal(s.ids.sendNewsletterBtn.disabled, true);
  assert.equal(s.ids.newsletterRecipientCount.textContent, '0');
  await s.ids.testNewsletterBtn.click();
  assert.equal(s.calls.length, 1);
  assert.equal(s.calls[0].url, '/admin/newsletter/test');
  assert.equal(s.ids.approveNewsletterTestBtn.disabled, false);
  assert.equal(s.ids.sendNewsletterBtn.disabled, true);
  s.ids.approveNewsletterTestBtn.click();
  assert.equal(s.calls.length, 1, 'approving must not send mail');
  s.selectAll();
  assert.equal(s.ids.sendNewsletterBtn.disabled, false);
  assert.equal(s.ids.newsletterRecipientCount.textContent, '2');
  s.confirmResult = false;
  s.submit();
  assert.equal(s.calls.length, 1);
  assert.equal(s.confirms[0], 'Are you sure you want to send this newsletter to 2 selected subscribers?');
  s.confirmResult = true;
  s.submit();
  await flush();
  assert.equal(s.calls.length, 2);
  assert.equal(s.calls[1].url, '/admin/newsletter');
  const data = s.calls[1].body;
  assert.equal(data.get('action'), 'send');
  assert.equal(data.get('test_approved'), '1');
  assert.equal(data.get('test_token'), 'test-proof');
  assert.equal(data.get('recipient_count'), '2');
  assert.deepEqual(data.getAll('recipient_ids'), ['1', '2']);
  assert.equal(s.fields.body_markdown.value, original);
  assert.equal(s.fields.source_blog_slug.value, 'edited source_blog_slug');
  assert.ok(s.recipients.every(box => box.checked));
  assert.equal(s.ids.sendNewsletterBtn.disabled, true, 'completed delivery consumes approval');
});

test('content edits require a new test, while changing recipients keeps approval', async () => {
  const s = setup();
  await s.ids.testNewsletterBtn.click();
  s.ids.approveNewsletterTestBtn.click();
  s.recipients[0].checked = true;
  s.recipients[0].emit('change');
  assert.equal(s.ids.sendNewsletterBtn.disabled, false);
  s.fields.body_markdown.value += ' changed';
  s.fields.body_markdown.emit('input');
  assert.equal(s.ids.sendNewsletterBtn.disabled, true);
  assert.equal(s.ids.approveNewsletterTestBtn.disabled, true);
  s.submit();
  await flush();
  assert.equal(s.calls.length, 1);
});

test('saving and implicit Enter submissions save a draft without sending or losing approval', async () => {
  const s = setup();
  s.selectAll();
  await s.ids.testNewsletterBtn.click();
  s.ids.approveNewsletterTestBtn.click();
  s.submit(null);
  await flush();
  assert.equal(s.calls.at(-1).body.get('action'), 'draft');
  assert.equal(s.confirms.length, 0);
  assert.equal(s.ids.sendNewsletterBtn.disabled, false);
  assert.ok(s.recipients.every(box => box.checked));
  assert.equal(s.fields.subject.value, 'edited subject');
  assert.equal(s.calls.at(-1).body.get('greeting_template'), 'edited greeting_template');
});

test('greeting edits invalidate approval and the new greeting is included in the next test', async () => {
  const s = setup();
  await s.ids.testNewsletterBtn.click();
  s.ids.approveNewsletterTestBtn.click();
  s.selectAll();
  assert.equal(s.ids.sendNewsletterBtn.disabled, false);
  s.fields.greeting_template.value = 'Hello {name}!';
  s.fields.greeting_template.emit('input');
  assert.equal(s.ids.sendNewsletterBtn.disabled, true);
  assert.equal(s.ids.approveNewsletterTestBtn.disabled, true);
  await s.ids.testNewsletterBtn.click();
  assert.equal(s.calls.at(-1).body.get('greeting_template'), 'Hello {name}!');
  assert.equal(s.fields.greeting_template.value, 'Hello {name}!');
});

test('failed tests and network errors never enable delivery or reset the editor', async () => {
  const s = setup();
  s.fetchResult = async () => { throw new Error('network'); };
  await s.ids.testNewsletterBtn.click();
  assert.equal(s.ids.sendNewsletterBtn.disabled, true);
  assert.equal(s.ids.approveNewsletterTestBtn.disabled, true);
  assert.equal(s.fields.body_markdown.value, 'edited body_markdown');
  assert.equal(s.fields.body_markdown.disabled, false);
  s.fetchResult = null;
  await s.ids.testNewsletterBtn.click();
  s.ids.approveNewsletterTestBtn.click();
  s.selectAll();
  s.fetchResult = async () => { throw new Error('network'); };
  s.submit();
  await flush();
  assert.match(s.ids.newsletterComposeStatus.textContent, /Check Recent sends/);
  assert.equal(s.calls.length, 3, 'no automatic retries');
  assert.equal(s.ids.sendNewsletterBtn.disabled, true);
  assert.equal(s.fields.body_markdown.value, 'edited body_markdown');
});

test('pending requests disable repeated clicks and content edits', async () => {
  const s = setup();
  let complete;
  s.fetchResult = () => new Promise(resolve => { complete = resolve; });
  const pending = s.ids.testNewsletterBtn.click();
  s.ids.testNewsletterBtn.click();
  s.submit();
  assert.equal(s.calls.length, 1);
  assert.equal(s.fields.body_markdown.disabled, true);
  complete({ok: true, json: async () => ({ok: true, test_token: 'proof', message: 'Test sent'})});
  await pending;
  assert.equal(s.fields.body_markdown.disabled, false);
  assert.equal(s.ids.approveNewsletterTestBtn.disabled, false);
});

test('missing test recipient disables testing while allowing draft saves', async () => {
  const s = setup('0');
  assert.equal(s.ids.testNewsletterBtn.disabled, true);
  await s.ids.testNewsletterBtn.click();
  assert.equal(s.calls.length, 0);
  s.submit(null);
  await flush();
  assert.equal(s.calls.at(-1).body.get('action'), 'draft');
  assert.equal(s.ids.testNewsletterBtn.disabled, true);
  assert.equal(s.ids.sendNewsletterBtn.disabled, true);
});
