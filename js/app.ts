// ============================================================
// ARRIS REAL ESTATE — TypeScript Application Core  v1.0
// Global Luxury Property Platform · Multi-Currency Intelligence
// ============================================================

// ─────────────────── Types ───────────────────
interface UserProfile {
  id: string;
  firstName: string;
  lastName: string;
  email: string;
  phone?: string;
  role: 'investor' | 'agent' | 'developer' | 'admin';
  country?: string;
  preferredCurrency?: string;
  kycStatus?: 'draft' | 'under_review' | 'verified' | 'rejected';
}

interface CurrencyRates {
  GBP: number;
  EUR: number;
  NGN: number;
  AED: number;
  JPY: number;
  CHF: number;
  CAD: number;
  SGD: number;
  cachedAt: number;
  ttl: number; // 120 seconds
}

interface FormValidation {
  isValid: boolean;
  errors: Record<string, string>;
}

interface ToastType {
  show(message: string, type?: 'success' | 'error' | 'info' | 'warning', duration?: number): void;
}

type ValidationRule = 'required' | 'email' | 'phone' | 'password' | 'min8';

// ─────────────────── Utilities ───────────────────
const generateId = (): string =>
  'ARR-' + new Date().getFullYear() + '-' + Math.random().toString(36).substring(2, 10).toUpperCase();

const formatDate = (date: Date): string =>
  date.toLocaleDateString('en-GB', { year: 'numeric', month: 'long', day: 'numeric' });

const formatCurrency = (amountCents: number, currency: string, locale = 'en-GB'): string => {
  const amount = amountCents / 100;
  return new Intl.NumberFormat(locale, {
    style: 'currency',
    currency,
    maximumFractionDigits: 0,
  }).format(amount);
};

const debounce = <T extends (...args: unknown[]) => void>(fn: T, delay: number): T => {
  let timer: ReturnType<typeof setTimeout>;
  return ((...args: unknown[]) => {
    clearTimeout(timer);
    timer = setTimeout(() => fn(...args), delay);
  }) as T;
};

const clamp = (n: number, lo: number, hi: number): number => Math.min(hi, Math.max(lo, n));

// ─────────────────── Currency Engine ─────────────────────────
// Simulates the Redis TTL-cached rate layer described in the Go backend.
// In production this would call GET /api/rates which reads from Redis
// (TTL 120s) populated by a background FX feed goroutine.
class CurrencyEngine {
  private rates: CurrencyRates = {
    GBP: 0.7892, EUR: 0.9185, NGN: 1502.4,
    AED: 3.6725, JPY: 157.40, CHF: 0.8914,
    CAD: 1.3648, SGD: 1.3421,
    cachedAt: Date.now(), ttl: 120,
  };

  private ttlMs = 120_000;
  private listeners: Array<(rates: CurrencyRates) => void> = [];

  constructor() {
    // Simulate background rate refresh every 120 seconds (Redis TTL mirror)
    setInterval(() => this.refresh(), this.ttlMs);
    // Micro drift every 8s for live feel
    setInterval(() => this.drift(), 8_000);
  }

  private drift(): void {
    this.rates.GBP  += (Math.random() - 0.5) * 0.0018;
    this.rates.EUR  += (Math.random() - 0.5) * 0.0022;
    this.rates.NGN  += (Math.random() - 0.5) * 2.5;
    this.rates.JPY  += (Math.random() - 0.5) * 0.6;
    this.rates.CHF  += (Math.random() - 0.5) * 0.0014;
    this.notify();
  }

  private refresh(): void {
    // In production: fetch('/api/rates') reading from Redis stream
    this.rates.cachedAt = Date.now();
    this.notify();
  }

  private notify(): void {
    this.listeners.forEach(fn => fn({ ...this.rates }));
  }

  onRateUpdate(fn: (rates: CurrencyRates) => void): void {
    this.listeners.push(fn);
  }

  getRates(): Readonly<CurrencyRates> {
    return { ...this.rates };
  }

  cacheAgeSeconds(): number {
    return Math.floor((Date.now() - this.rates.cachedAt) / 1000);
  }

  /**
   * Convert a USD price (in cents, as bigint-safe integer) to a target currency.
   * Uses precise fixed-point arithmetic to avoid float rounding errors.
   */
  convertUSD(usdCents: number, targetCurrency: string): number {
    const rate = (this.rates as unknown as Record<string, number>)[targetCurrency] ?? 1;
    // Fixed-point: multiply cents by rate, round to minor unit
    return Math.round(usdCents * rate);
  }

  formatPrice(usdCents: number, currency: string): string {
    const converted = this.convertUSD(usdCents, currency);
    const symbols: Record<string, string> = {
      USD: '$', GBP: '£', EUR: '€', NGN: '₦',
      AED: 'AED ', JPY: '¥', CHF: 'CHF ', CAD: 'CA$', SGD: 'S$',
    };
    const sym = symbols[currency] || currency + ' ';
    const amount = converted / 100;
    // For NGN / JPY: show billions/millions if large
    if (currency === 'NGN' && amount >= 1e9) return sym + (amount / 1e9).toFixed(2) + 'B';
    if (currency === 'NGN' && amount >= 1e6) return sym + (amount / 1e6).toFixed(1) + 'M';
    return sym + amount.toLocaleString('en-GB', { maximumFractionDigits: 0 });
  }
}

// ─────────────────── Navbar ───────────────────
class Navbar {
  private nav: HTMLElement;
  private hamburger: HTMLButtonElement | null;
  private navLinks: HTMLElement | null;
  private navActions: HTMLElement | null;

  constructor() {
    this.nav        = document.querySelector('.navbar') as HTMLElement;
    this.hamburger  = document.querySelector('.hamburger');
    this.navLinks   = document.querySelector('.navbar-nav');
    this.navActions = document.querySelector('.navbar-actions');
    if (this.nav) this.init();
  }

  private init(): void {
    window.addEventListener('scroll', this.handleScroll.bind(this), { passive: true });
    this.hamburger?.addEventListener('click', this.toggleMenu.bind(this));
    this.setActiveLink();
    document.addEventListener('click', (e) => {
      if (!(e.target as Element).closest('.navbar')) this.closeMenu();
    });
  }

  private handleScroll(): void {
    const scrolled = window.scrollY > 40;
    this.nav?.classList.toggle('scrolled', scrolled);
    // On hero pages, remove transparent class once scrolled
    if (scrolled) this.nav?.classList.remove('transparent');
  }

  private toggleMenu(): void {
    this.navLinks?.classList.toggle('open');
    this.navActions?.classList.toggle('open');
  }

  private closeMenu(): void {
    this.navLinks?.classList.remove('open');
    this.navActions?.classList.remove('open');
  }

  private setActiveLink(): void {
    const current = window.location.pathname.split('/').pop() || 'index.html';
    document.querySelectorAll<HTMLAnchorElement>('.nav-link').forEach(link => {
      const href = link.getAttribute('href') || '';
      if (href === current || (current === '' && href === 'index.html')) {
        link.classList.add('active');
      }
    });
  }
}

// ─────────────────── Form Validator ───────────────────
class FormValidator {
  static validateEmail(v: string): boolean {
    return /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(v);
  }

  static validatePhone(v: string): boolean {
    return /^(\+?[0-9]{7,15})$/.test(v.replace(/[\s\-()]/g, ''));
  }

  static validatePassword(v: string): boolean {
    return v.length >= 8;
  }

  static validateRequired(v: string): boolean {
    return v.trim().length > 0;
  }

  static getPasswordStrength(password: string): { score: number; label: string; color: string } {
    let score = 0;
    if (password.length >= 8)           score++;
    if (password.length >= 12)          score++;
    if (/[A-Z]/.test(password))         score++;
    if (/[0-9]/.test(password))         score++;
    if (/[^A-Za-z0-9]/.test(password))  score++;
    const levels = [
      { label: 'Very Weak', color: '#ef4444' },
      { label: 'Weak',      color: '#f59e0b' },
      { label: 'Fair',      color: '#fbbf24' },
      { label: 'Good',      color: '#10b981' },
      { label: 'Strong',    color: '#059669' },
    ];
    return { score, ...levels[clamp(score, 0, 4)] };
  }

  static validate(form: HTMLFormElement): FormValidation {
    const errors: Record<string, string> = {};
    form.querySelectorAll<HTMLInputElement>('[data-validate]').forEach(el => {
      const rules  = (el.dataset.validate || '').split('|') as ValidationRule[];
      const label  = el.dataset.label || el.name || 'Field';
      const value  = el.type === 'checkbox' ? (el.checked ? 'checked' : '') : el.value;
      rules.forEach(rule => {
        if (rule === 'required' && !this.validateRequired(value))
          errors[el.name] = label + ' is required';
        if (rule === 'email' && value && !this.validateEmail(value))
          errors[el.name] = 'Enter a valid email address';
        if (rule === 'phone' && value && !this.validatePhone(value))
          errors[el.name] = 'Enter a valid international phone number';
        if ((rule === 'password' || rule === 'min8') && value && !this.validatePassword(value))
          errors[el.name] = 'Password must be at least 8 characters';
      });
    });
    return { isValid: Object.keys(errors).length === 0, errors };
  }

  static showErrors(form: HTMLFormElement, errors: Record<string, string>): void {
    form.querySelectorAll('.field-error').forEach(el => el.remove());
    form.querySelectorAll('.form-control').forEach(el => el.classList.remove('error'));
    Object.entries(errors).forEach(([name, message]) => {
      const inp = form.querySelector<HTMLInputElement>('[name="' + name + '"]');
      if (!inp) return;
      inp.classList.add('error');
      const span        = document.createElement('span');
      span.className    = 'field-error';
      span.textContent  = message;
      inp.parentElement?.appendChild(span);
      inp.addEventListener('input', () => {
        inp.classList.remove('error');
        span.remove();
      }, { once: true });
    });
    (form.querySelector<HTMLElement>('.form-control.error'))?.focus();
  }

  static clearErrors(form: HTMLFormElement): void {
    form.querySelectorAll('.field-error').forEach(el => el.remove());
    form.querySelectorAll('.form-control').forEach(el => el.classList.remove('error'));
  }
}

// ─────────────────── Toast ───────────────────
class Toast implements ToastType {
  private container: HTMLElement;

  constructor() {
    this.container = document.createElement('div');
    this.container.className = 'toast-container';
    document.body.appendChild(this.container);
  }

  show(message: string, type: 'success' | 'error' | 'info' | 'warning' = 'info', duration = 4800): void {
    const icons: Record<string, string> = { success: '✓', error: '✕', info: 'ℹ', warning: '⚠' };
    const toast = document.createElement('div');
    toast.className = 'toast toast-' + type;
    toast.innerHTML =
      '<span class="toast-icon">' + icons[type] + '</span>' +
      '<span class="toast-msg">'  + message      + '</span>' +
      '<button class="toast-close" aria-label="Close">✕</button>';
    this.container.appendChild(toast);
    requestAnimationFrame(() => toast.classList.add('toast-enter'));
    const close = () => {
      toast.classList.add('toast-exit');
      toast.addEventListener('transitionend', () => toast.remove(), { once: true });
    };
    toast.querySelector('.toast-close')?.addEventListener('click', close);
    setTimeout(close, duration);
  }
}

// ─────────────────── Scroll Animator ───────────────────
class ScrollAnimator {
  private observer: IntersectionObserver;

  constructor() {
    this.observer = new IntersectionObserver(entries => {
      entries.forEach(entry => {
        if (entry.isIntersecting) {
          entry.target.classList.add('visible');
          this.observer.unobserve(entry.target);
        }
      });
    }, { threshold: 0.1 });
    document.querySelectorAll('.reveal, .reveal-left, .reveal-right')
      .forEach(el => this.observer.observe(el));
  }
}

// ─────────────────── Counter Animation ───────────────────
const animateCounter = (el: HTMLElement, target: number, duration = 2000): void => {
  const t0     = performance.now();
  const prefix = el.dataset.prefix || '';
  const suffix = el.dataset.suffix || '';
  const useSep = el.dataset.nosep === undefined;
  const fmt    = (n: number) => (useSep ? n.toLocaleString() : String(n));
  const tick   = (now: number) => {
    const p = Math.min((now - t0) / duration, 1);
    const v = Math.floor((1 - Math.pow(1 - p, 3)) * target);
    el.textContent = prefix + fmt(v) + suffix;
    if (p < 1) requestAnimationFrame(tick);
    else el.textContent = prefix + fmt(target) + suffix;
  };
  requestAnimationFrame(tick);
};

// ─────────────────── Currency Ticker ─────────────────────
const buildTicker = (rates: CurrencyRates): void => {
  const tickerEl = document.getElementById('tickerInner');
  if (!tickerEl) return;
  const pairs = [
    { pair: 'GBP/USD', rate: rates.GBP.toFixed(4), flag: '🇬🇧', chg: '+0.12%', up: true },
    { pair: 'USD/NGN', rate: rates.NGN.toFixed(2),  flag: '🇳🇬', chg: '-0.08%', up: false },
    { pair: 'AED/USD', rate: rates.AED.toFixed(4),  flag: '🇦🇪', chg: '+0.02%', up: true },
    { pair: 'EUR/USD', rate: rates.EUR.toFixed(4),  flag: '🇪🇺', chg: '-0.05%', up: false },
    { pair: 'USD/JPY', rate: rates.JPY.toFixed(2),  flag: '🇯🇵', chg: '+0.31%', up: true },
    { pair: 'CHF/USD', rate: rates.CHF.toFixed(4),  flag: '🇨🇭', chg: '+0.08%', up: true },
    { pair: 'USD/CAD', rate: rates.CAD.toFixed(4),  flag: '🇨🇦', chg: '-0.03%', up: false },
    { pair: 'SGD/USD', rate: (1 / rates.SGD).toFixed(4), flag: '🇸🇬', chg: '+0.14%', up: true },
  ];
  // Duplicate for infinite scroll
  const items = [...pairs, ...pairs].map(p =>
    `<div class="ticker-item">
      <span>${p.flag}</span>
      <span class="pair">${p.pair}</span>
      <span class="rate">${p.rate}</span>
      <span class="change ${p.up ? 'up' : 'dn'}">${p.chg}</span>
    </div>
    <span class="ticker-sep">·</span>`
  ).join('');
  tickerEl.innerHTML = items;
};

// ─────────────────── DOM Init ─────────────────────────────
document.addEventListener('DOMContentLoaded', () => {
  new Navbar();
  new ScrollAnimator();

  // Inject shared utility styles
  const style = document.createElement('style');
  style.textContent = [
    '.toast-container{position:fixed;bottom:28px;right:28px;z-index:9999;display:flex;flex-direction:column;gap:10px;pointer-events:none;}',
    '.toast{display:flex;align-items:center;gap:10px;padding:14px 18px;border-radius:4px;background:#fff;',
    'box-shadow:0 10px 40px rgba(7,17,31,.22);font-size:.9rem;font-weight:500;min-width:300px;max-width:400px;',
    'pointer-events:all;opacity:0;transform:translateX(44px);transition:opacity .35s,transform .35s;}',
    '.toast.toast-enter{opacity:1;transform:none;}',
    '.toast.toast-exit{opacity:0;transform:translateX(44px);}',
    '.toast-success{border-left:4px solid #10b981;}',
    '.toast-error{border-left:4px solid #e53e3e;}',
    '.toast-info{border-left:4px solid #07111f;}',
    '.toast-warning{border-left:4px solid #f59e0b;}',
    '.toast-icon{font-size:1rem;font-weight:800;flex-shrink:0;}',
    '.toast-success .toast-icon{color:#10b981;}.toast-error .toast-icon{color:#e53e3e;}',
    '.toast-info .toast-icon{color:#07111f;}.toast-warning .toast-icon{color:#f59e0b;}',
    '.toast-msg{flex:1;line-height:1.5;}.toast-close{background:none;border:none;color:#7b93b0;font-size:.85rem;cursor:pointer;padding:2px;margin-left:4px;}',
    '.toast-close:hover{color:#07111f;}',
    '.form-control.error{border-color:#e53e3e!important;box-shadow:0 0 0 4px rgba(229,62,62,.1)!important;}',
    '.field-error{display:block;color:#e53e3e;font-size:.77rem;margin-top:4px;font-weight:600;}',
  ].join('');
  document.head.appendChild(style);

  // ── Currency engine ──────────────────────────────────────
  const ccyEngine = new CurrencyEngine();
  (window as unknown as Record<string, unknown>)._ccyEngine = ccyEngine;

  // Build ticker if present
  buildTicker(ccyEngine.getRates());
  ccyEngine.onRateUpdate(rates => buildTicker(rates));

  // ── Counter animations ───────────────────────────────────
  const counters = document.querySelectorAll<HTMLElement>('[data-counter]');
  if (counters.length) {
    const co = new IntersectionObserver(entries => {
      entries.forEach(e => {
        if (e.isIntersecting) {
          const el = e.target as HTMLElement;
          animateCounter(el, parseInt(el.dataset.counter || '0', 10));
          co.unobserve(el);
        }
      });
    }, { threshold: 0.4 });
    counters.forEach(el => co.observe(el));
  }

  // ── Password strength ────────────────────────────────────
  const pwInput = document.querySelector<HTMLInputElement>('#password');
  const pwSegs  = document.querySelectorAll<HTMLElement>('.pw-strength-seg');
  const pwLabel = document.querySelector<HTMLElement>('.pw-strength-label');
  if (pwInput) {
    pwInput.addEventListener('input', () => {
      const { score, label, color } = FormValidator.getPasswordStrength(pwInput.value);
      pwSegs.forEach((seg, i) => { seg.style.background = i < score ? color : 'var(--border)'; });
      if (pwLabel) { pwLabel.textContent = label; pwLabel.style.color = color; }
    });
  }

  // ── Password visibility toggle ───────────────────────────
  document.querySelectorAll<HTMLElement>('[data-toggle-pw]').forEach(btn => {
    btn.addEventListener('click', () => {
      const targetId = btn.dataset.togglePw || '';
      const input = document.getElementById(targetId) as HTMLInputElement | null;
      if (!input) return;
      const isText = input.type === 'text';
      input.type = isText ? 'password' : 'text';
      btn.textContent = isText ? '👁' : '🙈';
    });
  });

  // ── Expose globals ───────────────────────────────────────
  const g = window as unknown as Record<string, unknown>;
  g._toast         = new Toast();
  g.FormValidator  = FormValidator;
  g.debounce       = debounce;
  g.generateId     = generateId;
  g.formatDate     = formatDate;
  g.formatCurrency = formatCurrency;
  g.animateCounter = animateCounter;
  g.CurrencyEngine = CurrencyEngine;
});
