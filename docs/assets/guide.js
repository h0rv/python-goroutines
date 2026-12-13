// The menu and code samples remain usable without JavaScript.
const menu = document.querySelector('details.menu');
if (menu instanceof HTMLDetailsElement) {
  const small = matchMedia('(max-width: 46rem)');
  const fitMenu = () => { menu.open = !small.matches; };
  fitMenu();
  small.addEventListener('change', fitMenu);
  menu.addEventListener('click', (event) => {
    if (small.matches && event.target instanceof HTMLAnchorElement) menu.open = false;
  });
}

if (navigator.clipboard) {
  for (const sample of document.querySelectorAll('pre > code')) {
    const copy = document.createElement('button');
    copy.className = 'copy';
    copy.type = 'button';
    copy.textContent = 'Copy';
    copy.setAttribute('aria-live', 'polite');
    let reset = 0;
    copy.addEventListener('click', async () => {
      try {
        await navigator.clipboard.writeText(sample.textContent ?? '');
        copy.textContent = 'Copied';
      } catch {
        const range = document.createRange();
        range.selectNodeContents(sample);
        const selection = getSelection();
        selection?.removeAllRanges();
        selection?.addRange(range);
        copy.textContent = 'Copy manually';
      }
      clearTimeout(reset);
      reset = window.setTimeout(() => { copy.textContent = 'Copy'; }, 1600);
    });
    sample.after(copy);
  }
}
