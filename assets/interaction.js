// Exact critically damped step. Position and velocity survive retargeting.
function watcherSpring(initial, paint, frequency = 21) {
  let x = initial, v = 0, frame = 0, previous, target = initial;
  const motion = matchMedia('(prefers-reduced-motion: reduce)');
  function stop() { cancelAnimationFrame(frame); frame = 0; }
  function set(value, velocity = 0) {
    stop(); x = value; v = velocity; paint(x);
  }
  function tick(now) {
    const dt = Math.max(0, now - previous) / 1000;
    previous = now;
    const delta = x - target, b = v + frequency * delta;
    const decay = Math.exp(-frequency * dt);
    x = target + (delta + b * dt) * decay;
    v = (v - frequency * b * dt) * decay;
    if (motion.matches || (Math.abs(x - target) < .1 && Math.abs(v) < 2)) return set(target);
    paint(x);
    frame = requestAnimationFrame(tick);
  }
  function to(value) {
    target = value;
    if (motion.matches) return set(target);
    if (!frame) { previous = performance.now(); frame = requestAnimationFrame(tick); }
  }
  return { set, to, stop, get x() { return x; }, get velocity() { return v; } };
}

document.addEventListener('DOMContentLoaded', () => {
  const selector = 'a,button,[onclick],.rank-tab,.menu-btn';
  const returns = new WeakMap();
  let press;
  function release(event) {
    if (!press) return;
    const { el } = press;
    press = null;
    el.classList.remove('watcher-pressed');
    const spring = returns.get(el);
    if (event?.type === 'pointerup') spring?.to(1000);
    else spring?.set(1000);
  }
  document.addEventListener('pointerdown', e => {
    release();
    const el = e.target.closest(selector);
    if (!e.isPrimary || e.button || !el || el.matches(':disabled,[aria-disabled=true]')) return;
    press = { el, x: e.clientX, y: e.clientY };
    el.classList.add('watcher-pressed');
    if (!matchMedia('(prefers-reduced-motion: reduce)').matches) {
      if (!returns.has(el)) {
        returns.set(el, watcherSpring(1000, value => {
          if (value === 1000) el.style.removeProperty('--press-scale');
          else el.style.setProperty('--press-scale', value / 1000);
        }, 34));
      }
      returns.get(el).set(el.matches('.news-item,.card a,.news-card,.rank-row,.article-nav-link') ? 989 : 976);
    }
  }, true);
  window.addEventListener('pointermove', e => {
    if (press && Math.hypot(e.clientX - press.x, e.clientY - press.y) >= 6) release();
  }, true);
  for (const type of ['pointerup', 'pointercancel', 'dragstart', 'pagehide']) {
    window.addEventListener(type, release, true);
  }

  window.addEventListener('blur', release);
  const menu = document.querySelector('.mobile-nav');
  const button = document.querySelector('.menu-btn');
  if (!menu || !button) return;
  button.setAttribute('aria-controls', menu.id);
  button.setAttribute('aria-label', 'メニュー');
  if (button.tagName !== 'BUTTON') {
    button.tabIndex = 0;
    button.setAttribute('role', 'button');
    button.addEventListener('keydown', e => {
      if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); button.click(); }
    });
  }
  const clip = document.createElement('div');
  clip.style.overflow = 'hidden';
  menu.before(clip);
  clip.append(menu);
  const spring = watcherSpring(0, height => { clip.style.height = Math.max(0, height) + 'px'; }, 26);
  const desktop = matchMedia('(min-width: 768px)');
  function sync() {
    const open = menu.classList.contains('open') && !desktop.matches;
    menu.inert = !open;
    button.setAttribute('aria-expanded', String(open));
    spring.to(open ? menu.offsetHeight : 0);
  }
  clip.style.height = '0px';
  menu.classList.add('watcher-menu');
  new MutationObserver(sync).observe(menu, { attributes: true, attributeFilter: ['class'] });
  new ResizeObserver(sync).observe(menu);
  desktop.addEventListener('change', sync);
  document.addEventListener('keydown', e => {
    if (e.key === 'Escape' && !menu.inert) { menu.classList.remove('open'); button.focus(); }
  });
  sync();
});
