document.addEventListener('DOMContentLoaded', () => {
  const form = document.getElementById('newsletterComposeForm');
  if (!form) return;

  const testButton = document.getElementById('testNewsletterBtn');
  const approveButton = document.getElementById('approveNewsletterTestBtn');
  const sendButton = document.getElementById('sendNewsletterBtn');
  const testStatus = document.getElementById('newsletterTestStatus');
  const status = document.getElementById('newsletterComposeStatus');
  const recipientCount = document.getElementById('newsletterRecipientCount');
  const selectAll = document.getElementById('newsletterRecipientSelectAll');
  const recipients = Array.from(form.querySelectorAll('.newsletter-recipient'));
  const testConfigured = form.dataset.testConfigured !== '0';
  const contentFields = ['subject', 'preheader', 'greeting_template', 'body_markdown', 'source_blog_slug'];
  let testToken = '';
  let testedContent = '';
  let approved = false;
  let busy = false;

  const contentSnapshot = () => JSON.stringify(contentFields.map((name) => form.elements[name].value));
  const selectedCount = () => recipients.filter((box) => box.checked).length;

  function updateControls() {
    const count = selectedCount();
    recipientCount.textContent = String(count);
    if (selectAll) {
      selectAll.checked = recipients.length > 0 && count === recipients.length;
      selectAll.indeterminate = count > 0 && count < recipients.length;
    }
    testButton.disabled = busy || !testConfigured;
    approveButton.disabled = busy || !testToken || approved;
    sendButton.disabled = busy || !approved || !testToken || count === 0;
    sendButton.textContent = `3. Send to selected (${count})`;
  }

  function showStatus(message, ok) {
    status.textContent = message;
    status.className = `rounded-md border px-4 py-3 text-sm ${ok
      ? 'border-emerald-200 bg-emerald-50 text-emerald-800'
      : 'border-amber-200 bg-amber-50 text-amber-800'}`;
  }

  function clearApproval(message) {
    testToken = '';
    testedContent = '';
    approved = false;
    testStatus.textContent = message;
    updateControls();
  }

  contentFields.forEach((name) => form.elements[name].addEventListener('input', () => {
    if (testToken) clearApproval('Content changed. Send a new test email before approving it.');
  }));
  recipients.forEach((box) => box.addEventListener('change', updateControls));
  if (selectAll) selectAll.addEventListener('change', () => {
    recipients.forEach((box) => { box.checked = selectAll.checked; });
    updateControls();
  });

  // Keep the same form, text, recipients and scroll position after every action.
  async function submitAction(action) {
    if (busy || !form.reportValidity()) return;
    if (action === 'test' && !testConfigured) return;
    const data = new FormData(form);
    data.set('action', action);
    if (action === 'send') {
      data.set('test_token', testToken);
      data.set('test_approved', approved ? '1' : '0');
      data.set('recipient_count', String(selectedCount()));
    }
    const snapshot = contentSnapshot();
    if (action === 'test') clearApproval('Sending a test email…');
    const controls = Array.from(form.elements).map((element) => [element, element.disabled]);
    controls.forEach(([element]) => { element.disabled = true; });
    busy = true;
    showStatus(action === 'test' ? 'Sending test email…' : action === 'send' ? 'Sending newsletter…' : 'Saving draft…', true);
    updateControls();
    try {
      const response = await fetch(action === 'test' ? form.dataset.testUrl : form.getAttribute('action'), {
        method: 'POST',
        body: data,
        headers: { 'X-Requested-With': 'fetch' },
        redirect: 'error',
      });
      const result = await response.json();
      const ok = response.ok && result.ok;
      showStatus(result.message || 'The request could not be completed. Your editor is still open.', ok);
      if (action === 'test') {
        if (ok && result.test_token && snapshot === contentSnapshot()) {
          testToken = result.test_token;
          testedContent = snapshot;
          testStatus.textContent = 'Check the test in your inbox, then click Looks good.';
        } else {
          clearApproval('The test was not completed. Send another test before approving it.');
        }
      } else if (action === 'send' && result.delivery_finished) {
        clearApproval('Delivery finished. Send a new test before starting another delivery.');
      } else if (action === 'send' && response.status === 409) {
        clearApproval('Review the message below and send a new test before continuing.');
      }
    } catch (_error) {
      showStatus(action === 'send'
        ? 'The delivery result could not be confirmed. Check Recent sends before starting another delivery. Your editor is still open.'
        : 'The request could not be completed. Your editor is still open. Please try again.', false);
      if (action === 'send') clearApproval('Check Recent sends to confirm the delivery status.');
      if (action === 'test') clearApproval('Send a test email to start.');
    } finally {
      controls.forEach(([element, wasDisabled]) => { element.disabled = wasDisabled; });
      busy = false;
      updateControls();
    }
  }

  testButton.addEventListener('click', () => submitAction('test'));
  approveButton.addEventListener('click', () => {
    if (busy || !testToken) return;
    if (testedContent !== contentSnapshot()) {
      clearApproval('Content changed. Send a new test email before approving it.');
      return;
    }
    approved = true;
    testStatus.textContent = 'Test approved. Choose your recipients, then send to selected.';
    updateControls();
  });

  form.addEventListener('submit', (event) => {
    event.preventDefault();
    if (busy) return;
    const action = event.submitter?.value || 'draft';
    if (action === 'send') {
      if (!approved || !testToken || testedContent !== contentSnapshot()) {
        clearApproval('Send a test email and click Looks good before sending.');
        return;
      }
      const count = selectedCount();
      if (!count) return;
      if (!window.confirm(`Are you sure you want to send this newsletter to ${count} selected subscriber${count === 1 ? '' : 's'}?`)) return;
    }
    submitAction(action);
  });
  updateControls();
});
