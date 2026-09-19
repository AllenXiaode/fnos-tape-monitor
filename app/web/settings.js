/* Shared by first-run setup, permanent settings and the player identity. */
(() => {
  'use strict';
  const get = id => document.getElementById(id);
  const firstRun = document.body.dataset.firstRun === 'true';
  const form = get('installationForm');
  let environment = null, loading = 0, saving = false, current = null;
  const status = message => { if (get('installationStatus')) get('installationStatus').textContent = message; };

  function identity(data) {
    current = data;
    document.querySelectorAll('[data-site-brand]').forEach(node => { node.textContent = data.site_name; });
    const page = document.body.dataset.pageTitle;
    if (page) document.title = `${page} · ${data.site_name}`;
    window.dispatchEvent(new CustomEvent('tape-settings-changed', {detail: data}));
  }
  function fill(data) {
    if (!form) return;
    get('installationSiteName').value = data.site_name;
    get('installationBaseUrl').value = data.public_base_url;
    const n = data.max_file_bytes;
    const unit = [1073741824,1048576,1024,1].find(x => n >= x && n % x === 0) || 1;
    get('installationSizeUnit').value = String(unit);
    get('installationMaxFile').value = String(n / unit);
  }
  async function load() {
    const sequence = ++loading;
    try {
      const response = await fetch('/api/installation/settings', {cache:'no-store'});
      const data = await response.json();
      if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
      if (sequence !== loading) return;
      if (firstRun && !data.setup_required) { location.replace('/#settings'); return; }
      environment = data.environment;
      fill(data); identity(data);
      if (form) { get('saveInstallation').disabled = false; get('resetInstallation').disabled = false; }
      status(firstRun ? '确认下面的设置后，即可开始使用。' : (data.source === 'web' ? '已载入保存的设置' : '当前使用环境变量默认值'));
      return data;
    } catch (error) { status(`读取设置失败：${error.message}`); }
  }
  async function save(event) {
    event.preventDefault();
    if (saving || !environment) return;
    const limit = Number(get('installationMaxFile').value) * Number(get('installationSizeUnit').value);
    if (!Number.isSafeInteger(limit) || limit < 1) { status('请填写有效的单文件上限'); return; }
    const button = get('saveInstallation'); saving = true; button.disabled = true;
    try {
      const response = await fetch('/api/installation/settings', {method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({site_name:get('installationSiteName').value.trim(),public_base_url:get('installationBaseUrl').value.trim(),max_file_bytes:limit})});
      const data = await response.json();
      if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
      fill(data); identity(data);
      if (firstRun) { location.replace('/#device'); return; }
      status('设置已保存并生效。二维码地址修改后，请重新生成封面。');
      window.dispatchEvent(new CustomEvent('tape-settings-saved', {detail:data}));
    } catch (error) { status(`保存失败：${error.message}`); }
    finally { saving = false; button.disabled = false; }
  }
  if (form) {
    form.addEventListener('submit', save);
    get('resetInstallation').addEventListener('click', () => {
      if (environment) { fill(environment); status('已填入环境变量默认值，点击保存后生效'); }
    });
  }
  window.TapeSettingsUI = {load, get current() { return current; }};
  load();
})();
