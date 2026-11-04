(() => {
  let apiPromise;

  function loadApi() {
    if (window.turnstile) return Promise.resolve(window.turnstile);
    if (apiPromise) return apiPromise;

    apiPromise = new Promise((resolve, reject) => {
      const script = document.createElement('script');
      const timeout = setTimeout(fail, 15000);
      function fail() {
        clearTimeout(timeout);
        script.remove();
        reject(new Error('Could not load the anti-spam check. Please try again.'));
      }
      window.pabulibTurnstileReady = () => {
        clearTimeout(timeout);
        resolve(window.turnstile);
      };
      script.src = 'https://challenges.cloudflare.com/turnstile/v0/api.js?render=explicit&onload=pabulibTurnstileReady';
      script.async = true;
      script.onerror = fail;
      document.head.appendChild(script);
    }).catch(error => {
      apiPromise = null;
      throw error;
    });
    return apiPromise;
  }

  window.PabulibNewsletterVerification = form => {
    const container = form.querySelector('[data-newsletter-turnstile]');
    let challenge = null;
    let widgetId = null;

    function reset(error = new DOMException('Verification cancelled.', 'AbortError')) {
      if (challenge) {
        clearTimeout(challenge.timeout);
        challenge.reject(error);
        challenge = null;
      }
      if (widgetId !== null) {
        window.turnstile.remove(widgetId);
        widgetId = null;
      }
      if (container) container.hidden = true;
    }

    function getToken() {
      if (!container) return Promise.resolve('');
      // Leave a small margin before Cloudflare's five-minute token expiry.
      if (challenge && challenge.expiresAt && Date.now() >= challenge.expiresAt) reset();
      if (challenge) return challenge.promise;

      const current = {};
      current.promise = new Promise((resolve, reject) => {
        current.resolve = resolve;
        current.reject = reject;
      });
      challenge = current;
      const fail = message => {
        if (challenge === current) reset(new Error(message));
      };
      current.timeout = setTimeout(() => {
        fail('The anti-spam check timed out. Please try again.');
      }, 120000);

      loadApi().then(api => {
        // Dismissing the banner while the script loads must not open a widget.
        if (challenge !== current) return;
        container.hidden = false;
        widgetId = api.render(container, {
          sitekey: container.dataset.sitekey,
          action: 'newsletter_signup',
          appearance: 'interaction-only',
          size: 'normal',
          theme: 'light',
          retry: 'never',
          'refresh-expired': 'never',
          'refresh-timeout': 'never',
          'response-field': false,
          callback: token => {
            if (challenge !== current) return;
            if (!token) {
              fail('The anti-spam check failed. Please try again.');
              return;
            }
            clearTimeout(current.timeout);
            current.expiresAt = Date.now() + 290000;
            container.hidden = true;
            current.resolve(token);
          },
          'error-callback': () => {
            fail('The anti-spam check failed. Please try again.');
            return true;
          },
          'expired-callback': () => fail('The anti-spam check expired. Please try again.'),
          'timeout-callback': () => fail('The anti-spam check timed out. Please try again.'),
          'unsupported-callback': () => fail('Please use an up-to-date browser to complete the anti-spam check.'),
        });
      }).catch(error => fail(error.message));
      return current.promise;
    }

    form.addEventListener('focusin', event => {
      if (event.target.matches('input[name="name"], input[name="email"]')) {
        // A failed background check is retried on the next focus or submission.
        getToken().catch(() => {});
      }
    });

    return {enabled: Boolean(container), getToken, reset};
  };
})();
