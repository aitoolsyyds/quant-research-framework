(() => {
  let version;
  let checking = false;
  async function checkUpdate() {
    if (checking) return;
    checking = true;
    try {
      const response = await fetch('/api/dev-version', {cache: 'no-store'});
      if (!response.ok) return;
      const state = await response.json();
      if (version && version !== state.version) {
        const editing = [...document.querySelectorAll('input, textarea, select')]
          .some(field => field === document.activeElement);
        if (!editing) location.reload();
      } else {
        version = state.version;
      }
    } catch {
      // Retry after the local backend finishes restarting.
    } finally {
      checking = false;
    }
  }
  checkUpdate();
  setInterval(checkUpdate, 2000);
})();
