/* Existing Snoopy search, with optional homepage companion reactions. No new API. */
(() => {
  const toggle = document.getElementById('snoopy-search-toggle');
  const bubble = document.getElementById('snoopy-search-bubble');
  const close = document.getElementById('snoopy-search-close');
  const input = document.getElementById('global-search-input');
  if (!toggle || !bubble || !close || !input) return;

  // The Studio preview shares this search script but does not opt into the pet.
  const companion = toggle.closest('[data-companion]');
  let napTimer;
  let reactionTimer;
  let visible = true;

  function clearTimers() {
    window.clearTimeout(napTimer);
    window.clearTimeout(reactionTimer);
  }

  // Snoopy's balloon always reads "Ask me anything"; states only change his pose.
  function setState(state) {
    if (!companion) return;
    companion.dataset.state = state;
  }

  function scheduleNap() {
    window.clearTimeout(napTimer);
    if (!companion || document.hidden || !visible || !bubble.hidden) return;
    napTimer = window.setTimeout(() => {
      setState('sleepy');
    }, 45000);
  }

  function settle() {
    clearTimers();
    setState(bubble.hidden ? 'idle' : 'listening');
    scheduleNap();
  }

  function sayHello() {
    if (!companion || !bubble.hidden) return;
    clearTimers();
    setState('hello');
    reactionTimer = window.setTimeout(settle, 900);
  }

  function setOpen(open, restoreFocus = false) {
    clearTimers();
    bubble.hidden = !open;
    toggle.setAttribute('aria-expanded', String(open));
    if (open) {
      setState('listening');
      input.focus();
    } else {
      const suggestions = document.getElementById('global-search-suggest');
      if (suggestions) suggestions.style.display = 'none';
      if (restoreFocus) toggle.focus();
      settle();
    }
  }
  toggle.addEventListener('click', () => setOpen(bubble.hidden));
  close.addEventListener('click', () => setOpen(false, true));
  document.addEventListener('keydown', event => {
    if (event.key === 'Escape' && !bubble.hidden) {
      event.preventDefault();
      setOpen(false, true);
    }
  });
  document.addEventListener('click', event => {
    if (!bubble.hidden && !bubble.contains(event.target) && !toggle.contains(event.target)) {
      setOpen(false);
    }
  });
  document.addEventListener('focusin', event => {
    if (!bubble.hidden && !bubble.contains(event.target) && !toggle.contains(event.target)) {
      setOpen(false);
    }
  });

  if (!companion) return;
  toggle.addEventListener('pointerenter', sayHello);
  toggle.addEventListener('focus', sayHello);

  function updateVisibility() {
    const suspended = document.hidden || !visible;
    companion.toggleAttribute('data-suspended', suspended);
    if (suspended) clearTimers();
    else settle();
  }
  document.addEventListener('visibilitychange', updateVisibility);
  window.addEventListener('pagehide', clearTimers);
  window.addEventListener('pageshow', updateVisibility);
  if ('IntersectionObserver' in window) {
    const observer = new IntersectionObserver(entries => {
      visible = entries[0].isIntersecting;
      updateVisibility();
    });
    observer.observe(companion);
  }
  updateVisibility();
})();
