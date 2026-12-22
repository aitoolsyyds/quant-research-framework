(() => {
  const renderedVersion = document.currentScript.dataset.version;
  let checking = false;

  async function checkUpdate() {
    if (checking) return;
    checking = true;
    try {
      const response = await fetch('/api/dev-version', {cache: 'no-store'});
      if (!response.ok) return;
      const {version} = await response.json();
      const field = document.activeElement;
      const editing = field?.matches('input, textarea, select') || field?.isContentEditable;
      if (version && version !== renderedVersion && !editing) location.reload();
    } catch {
      // Keep the last rendered page during a temporary local interruption.
    } finally {
      checking = false;
    }
  }

  checkUpdate();
  setInterval(checkUpdate, 1500);
})();
