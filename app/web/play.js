'use strict';

const $ = id => document.getElementById(id);
const MEDIA_EXTENSIONS = new Set([
  '3gp', 'avi', 'asf', 'divx', 'flv', 'img', 'iso', 'm2ts', 'm4v',
  'mkv', 'mov', 'mp4', 'mpeg', 'mpg', 'mts', 'mxf', 'ogm', 'ogv',
  'ts', 'vob', 'webm', 'wmv',
]);
const DIRECT_WEB_EXTENSIONS = new Set(['mp4', 'm4v', 'mov', 'webm', 'ogv']);
const DIRECT_SESSION_KEY = 'fnos-tape-playback-session-v2';
const TRANSCODE_SESSION_KEY = 'fnos-tape-web-transcode-v1';
const TOKEN_PATTERN = /^[A-Za-z0-9_-]{32,128}$/;
const SESSION_PATTERN = /^[0-9a-f]{32}$/;
const TRANSCODE_STORAGE_MS = 48 * 3600 * 1000;
const HLS_MANIFEST_TIMEOUT_MS = 8000;
const HLS_PLAYBACK_READY_TIMEOUT_MS = 15000;
const TIMELINE_SEEK_TIMEOUT_MS = 120000;
const TIMELINE_RANGE_TIMEOUT_MS = 30000;

if (!window.Artplayer) {
  throw new Error('ArtPlayer 5.4.0 未加载，网页播放器无法初始化');
}

// Infuse x-callback parameters include the one-time cache release token.  Read
// them once and scrub them before ArtPlayer (or any other third-party UI code)
// is constructed, so a context-menu/navigation referrer can never disclose it.
function consumeInfuseCallbackFromUrl() {
  const callback = {releaseToken: '', error: false, details: {}};
  try {
    const url = new URL(location.href);
    callback.releaseToken = url.searchParams.get('release') || '';
    callback.error = url.searchParams.get('infuse_result') === 'error'
      || url.searchParams.has('errorCode') || url.searchParams.has('errorMessage');
    for (const [key, param] of Object.entries({error_code: 'errorCode',
      error_message: 'errorMessage', error_domain: 'errorDomain'})) {
      callback.details[key] = safeInfuseErrorText(url.searchParams.get(param) || '');
    }
    let changed = false;
    for (const key of ['release', 'infuse_result', 'errorCode', 'errorMessage',
      'errorDomain', 'failedUrl', 'lastPlayedUrl', 'progress']) {
      if (!url.searchParams.has(key)) continue;
      url.searchParams.delete(key);
      changed = true;
    }
    if (changed) {
      history.replaceState(null, '', `${url.pathname}${url.search}${url.hash}`);
    }
  } catch {}
  return callback;
}

const infuseCallbackState = consumeInfuseCallbackFromUrl();
// ArtPlayer adds utility context-menu entries internally.  The tape player
// does not need them, and disabling the menu also removes its external link.
window.Artplayer.CONTEXTMENU = false;

const tapeTimelineControl = $('tapeTimeline');
const tapePlayer = new window.Artplayer({
  container: '#playerShell',
  url: '',
  theme: '#1890ff',
  lang: 'zh-cn',
  volume: 1,
  autoplay: false,
  loop: false,
  setting: true,
  playbackRate: true,
  pip: true,
  fullscreen: true,
  fullscreenWeb: true,
  hotkey: true,
  mutex: true,
  backdrop: true,
  playsInline: true,
  moreVideoAttr: {
    preload: 'none',
    playsInline: true,
  },
  proxy() {
    const video = document.createElement('video');
    video.id = 'player';
    video.setAttribute('playsinline', '');
    video.setAttribute('preload', 'none');
    video.setAttribute('aria-label', '影片画面');
    return video;
  },
  controls: [{
    name: 'tapeTimeline',
    position: 'top',
    index: 10,
    html: tapeTimelineControl,
  }],
});

// The native ArtPlayer progress bar only knows the duration of the currently
// generated HLS window.  Keep the tape-aware full-movie range in the ArtPlayer
// control area so seeking outside that window can ask the backend to resume at
// the requested movie position.
tapePlayer.controls.remove('progress');
tapePlayer.controls.remove('time');
tapePlayer.video.id = 'player';
// ArtPlayer retries option.url after a native video error. This application
// owns the media element through Hls.js and intentionally keeps option.url
// empty, so that retry races remux -> GPU generation changes. Keep ArtPlayer
// for controls/UI and let the application be the sole media-error owner.
tapePlayer.off('video:error');

let playbackAllowed = false;
let directAllowed = false;
let transcodeAllowed = false;
let accessScope = 'denied';
let currentPath = '';
let selected = null;
let lastPlayback = null;
let pendingPlayback = null;
let currentTranscode = null;
let issuePromise = null;
let actionBusy = false;
let directPollTimer = null;
let transcodePollTimer = null;
let transcodePollInFlight = false;
let hlsController = null;
let attachedPlaylist = '';
let hlsAttachAttempt = null;
let hlsAttachAttemptSequence = 0;
let transcodeWantsPlayback = false;
let timelineDragging = false;
let availableDuration = 0;
let pendingTimelineSeek = null;
let timelineSeekTask = Promise.resolve();
let timelineSeekFailure = '';
let trackSignature = '';
let hlsRecoveryAttempts = 0;
let streamWaitingTimer = null;
let playerSettingsOpen = false;
let directCompatibilityFallbackPromise = null;
const directCompatibilityFallbackPaths = new Set();
let lanRemuxGpuFallbackPromise = null;
const lanRemuxGpuFallbackSessions = new Set();
let directWebPlaybackToken = '';
let infuseOpening = null;

tapePlayer.on('setting', shown => {
  playerSettingsOpen = Boolean(shown);
  if (playerSettingsOpen) showPlayerControls();
});

function playerHasSource() {
  const player = $('player');
  return Boolean(
    attachedPlaylist || player.currentSrc || player.getAttribute('src'),
  );
}

function showPlayerControls() {
  // ArtPlayer owns hover, settings and auto-hide timing.  We only reveal its
  // controls after an explicit state change; no competing timer hides them.
  tapePlayer.controls.show = true;
}

function setPlayerSettingsOpen(open) {
  const hasTrackSettings = !$('trackControls').hidden;
  const canOpen = playerHasSource() || hasTrackSettings;
  playerSettingsOpen = Boolean(open && canOpen);
  tapePlayer.setting.show = playerSettingsOpen;
  if (playerSettingsOpen) showPlayerControls();
}

function setPlayerBuffering(buffering) {
  tapePlayer.loading.show = Boolean(
    buffering && playerHasSource() && !$('player').paused,
  );
}

// ArtPlayer asynchronously shows loading for its initial empty option.url.
// It also shows loading on loadstart after a source reset. Guard the actual
// loading transition (not just initialization) so idle/Infuse/cache-only pages
// cannot get stuck spinning, while a real browser media source can still load.
tapePlayer.on('loading', visible => {
  const player = $('player');
  if (visible && (!playerHasSource() || player.error || player.ended)) {
    tapePlayer.loading.show = false;
  }
});
setPlayerBuffering(false);

function showTimelineTooltip(value, percent = null) {
  const slider = $('timelineSeek');
  const maximum = Math.max(0, Number(slider.max) || 0);
  if (maximum <= 0) return;
  const target = Math.min(maximum, Math.max(0, Number(value) || 0));
  const ratio = percent === null
    ? target / maximum
    : Math.min(1, Math.max(0, Number(percent) || 0));
  const tooltip = $('timelineTooltip');
  tooltip.textContent = formatMediaTime(target);
  tooltip.style.left = `${(ratio * 100).toFixed(3)}%`;
  tooltip.hidden = false;
}

function hideTimelineTooltip() {
  $('timelineTooltip').hidden = true;
}

function extension(name) {
  const index = String(name).lastIndexOf('.');
  return index < 0 ? '' : String(name).slice(index + 1).toLowerCase();
}

function formatBytes(value) {
  let size = Number(value);
  if (!Number.isFinite(size)) return '—';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  let unit = 0;
  while (size >= 1024 && unit < units.length - 1) {
    size /= 1024;
    unit += 1;
  }
  return `${size >= 10 || unit === 0 ? size.toFixed(0) : size.toFixed(1)} ${units[unit]}`;
}

function formatMediaTime(value) {
  const seconds = Math.max(0, Math.floor(Number(value) || 0));
  const hours = Math.floor(seconds / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  const remainder = seconds % 60;
  return hours
    ? `${hours}:${String(minutes).padStart(2, '0')}:${String(remainder).padStart(2, '0')}`
    : `${minutes}:${String(remainder).padStart(2, '0')}`;
}

function timelineOffset() {
  return Math.max(0, Number(currentTranscode?.timelineOffsetSeconds) || 0);
}

function absolutePlaybackPosition() {
  return timelineOffset() + Math.max(0, Number($('player').currentTime) || 0);
}

function updatePlayerControls() {
  const player = $('player');
  const hasSource = playerHasSource();
  const shell = $('playerShell');
  shell.classList.toggle('has-source', hasSource);
  tapePlayer.template.$player.setAttribute(
    'aria-label',
    hasSource ? '影片播放器' : '尚未载入影片',
  );
  if (!hasSource && $('trackControls').hidden && playerSettingsOpen) {
    setPlayerSettingsOpen(false);
  }
  if (player.paused) tapePlayer.controls.show = true;
}

function updateTimeline({preview = null} = {}) {
  const player = $('player');
  const offset = timelineOffset();
  const mediaDuration = Number.isFinite(player.duration) ? player.duration : 0;
  const fullDuration = Math.max(
    0,
    Number(currentTranscode?.durationSeconds) || mediaDuration || 0,
  );
  const seekableEnd = player.seekable?.length
    ? Number(player.seekable.end(player.seekable.length - 1)) || 0
    : 0;
  availableDuration = Math.max(
    availableDuration,
    Number(currentTranscode?.generatedDurationSeconds) || 0,
    currentTranscode ? offset + seekableEnd : seekableEnd,
  );
  if (fullDuration > 0) availableDuration = Math.min(availableDuration, fullDuration);
  const slider = $('timelineSeek');
  const current = preview === null
    ? (pendingTimelineSeek?.target ?? absolutePlaybackPosition())
    : Math.max(0, Number(preview) || 0);
  const timelineMaximum = Math.max(0, fullDuration || availableDuration);
  slider.max = String(timelineMaximum);
  if (!timelineDragging) slider.value = String(Math.min(current, timelineMaximum || current));
  slider.disabled = Boolean(
    timelineMaximum <= 0
    || (!pendingTimelineSeek && currentTranscode && (
      !currentTranscode.trackSelectionConfirmed
      || !currentTranscode.trackSelectionConfigurable
    ))
  );
  $('timelineCurrent').textContent = formatMediaTime(current);
  $('timelineTotal').textContent = formatMediaTime(fullDuration || availableDuration);
  const playedPercent = timelineMaximum > 0
    ? Math.min(100, Math.max(0, (current / timelineMaximum) * 100))
    : 0;
  const availablePercent = timelineMaximum > 0
    ? Math.min(100, Math.max(playedPercent, (availableDuration / timelineMaximum) * 100))
    : 0;
  slider.style.setProperty('--played-percent', `${playedPercent.toFixed(3)}%`);
  slider.style.setProperty('--available-percent', `${availablePercent.toFixed(3)}%`);
  $('timelineHint').textContent = currentTranscode && fullDuration > 0
    ? `当前生成区间 ${formatMediaTime(offset)}–${formatMediaTime(availableDuration)} / 总时长 ${formatMediaTime(fullDuration)}；拖到未生成区间会从目标位置继续处理。`
    : fullDuration > 0
      ? `总时长 ${formatMediaTime(fullDuration)}`
    : availableDuration > 0
      ? `已生成可拖动范围 ${formatMediaTime(availableDuration)}`
      : '等待生成可拖动的播放时间轴。';
  updatePlayerControls();
}

function resetTimeline() {
  timelineDragging = false;
  availableDuration = 0;
  $('timelineSeek').max = '0';
  $('timelineSeek').value = '0';
  $('timelineSeek').disabled = true;
  $('timelineSeek').classList.remove('dragging');
  $('timelineSeek').style.setProperty('--played-percent', '0%');
  $('timelineSeek').style.setProperty('--available-percent', '0%');
  $('timelineCurrent').textContent = '0:00';
  $('timelineTotal').textContent = '0:00';
  hideTimelineTooltip();
  $('timelineHint').textContent = '等待生成可拖动的播放时间轴。';
  if (pendingTimelineSeek) updateTimeline();
  updatePlayerControls();
}

function cancelTimelineSeek() {
  if (!pendingTimelineSeek) return;
  pendingTimelineSeek.controller.abort();
  pendingTimelineSeek = null;
  actionBusy = false;
}

function assertTimelineSeek(attempt) {
  if (pendingTimelineSeek !== attempt || attempt.controller.signal.aborted) {
    throw new DOMException('定位已取消', 'AbortError');
  }
  if ((currentTranscode?.sessionId || '') !== attempt.sessionId) {
    throw new Error('播放会话已变化，请重新选择播放位置');
  }
  if (Date.now() >= attempt.deadline) throw new Error('定位等待超时，已有缓存保留，可重试');
}

// Every wait is bounded and cancellable. A late play()/fetch result must never
// announce success or restart the video after a newer seek or a stop action.
function awaitTimelineSeek(attempt, promise, timeoutMs, message) {
  assertTimelineSeek(attempt);
  return new Promise((resolve, reject) => {
    const signal = attempt.controller.signal;
    const finish = (error, value) => {
      clearTimeout(timer);
      signal.removeEventListener('abort', abort);
      if (error) reject(error);
      else {
        try { assertTimelineSeek(attempt); resolve(value); } catch (failure) { reject(failure); }
      }
    };
    const abort = () => finish(new DOMException('定位已取消', 'AbortError'));
    const timer = setTimeout(() => finish(new Error(message)), Math.max(1,
      Math.min(timeoutMs, attempt.deadline - Date.now())));
    signal.addEventListener('abort', abort, {once: true});
    Promise.resolve(promise).then(value => finish(null, value), error => finish(error));
  });
}

async function waitTimelineSeek(attempt, predicate, timeoutMs, message) {
  const deadline = Math.min(attempt.deadline, Date.now() + timeoutMs);
  while (true) {
    assertTimelineSeek(attempt);
    if (predicate()) return;
    if (Date.now() >= deadline) throw new Error(message);
    await awaitTimelineSeek(attempt, new Promise(resolve => setTimeout(resolve, 100)),
      Math.max(1, deadline - Date.now()), message);
  }
}

function browserCanSeek(relative) {
  const player = $('player');
  // Server progress is not the MediaSource duration. In particular, assigning
  // 40s to a browser which only knows a 12s EVENT playlist is clamped to 12s.
  if (player.readyState < 1 || (Number.isFinite(player.duration) && relative > player.duration)) return false;
  for (let i = 0; i < player.seekable.length; i += 1) {
    if (relative >= player.seekable.start(i) && relative <= player.seekable.end(i)) return true;
  }
  return false;
}

async function refreshTimelineSession(attempt) {
  const data = await awaitTimelineSeek(attempt, postJson('/api/tape/transcode-session', {
    session_id: currentTranscode.sessionId, token: currentTranscode.token,
  }), 15000, '读取播放状态超时，已有缓存保留，可重试');
  const transcode = data.transcode;
  if (!transcode?.resumable || transcode.session_id !== attempt.sessionId) {
    throw new Error('播放会话已结束或不能接管');
  }
  if (['failed', 'stopped'].includes(transcode.status)) {
    throw new Error(transcode.error || '播放流已停止');
  }
  showTranscodeSession(transcode, {announce: false, seekAttempt: attempt});
}

async function performTimelineSeek(attempt) {
  assertTimelineSeek(attempt);
  const player = $('player');
  let relative = Math.max(0, attempt.target - timelineOffset());
  if (currentTranscode) {
    // A target already known to the browser is a plain NAS-backed seek: no
    // reconfiguration, source-cache release, or tape operation is necessary.
    if (!attachedPlaylist || attempt.target < timelineOffset() || !browserCanSeek(relative)) {
      await refreshTimelineSession(attempt);
      while (!currentTranscode.trackSelectionConfigurable) {
        await awaitTimelineSeek(attempt, new Promise(resolve => setTimeout(resolve, 750)),
          1500, '等待播放流就绪超时');
        await refreshTimelineSession(attempt);
      }
      const offset = timelineOffset();
      const generated = Number(currentTranscode.generatedDurationSeconds) || offset;
      if (attempt.target < offset || attempt.target > generated) {
        setStatus(`正在定位到 ${formatMediaTime(attempt.target)}：从目标位置继续封装…`, 'warn');
        await configureTranscodeTracks(attempt.target, {seekAttempt: attempt});
        assertTimelineSeek(attempt);
      }
      while (!currentTranscode.playlistReady) {
        await awaitTimelineSeek(attempt, new Promise(resolve => setTimeout(resolve, 750)),
          1500, '等待目标播放分片超时');
        await refreshTimelineSession(attempt);
      }
      await attachTranscodePlayback(currentTranscode, {autoplay: false, seekAttempt: attempt});
      assertTimelineSeek(attempt);
      relative = Math.max(0, attempt.target - timelineOffset());
    }
    if (!browserCanSeek(relative)) {
      setStatus(`正在定位到 ${formatMediaTime(attempt.target)}：同步播放列表…`, 'warn');
      player.pause();
      // Restart playlist loading through the public Hls.js API, preserving
      // the MediaSource and postponing the actual seek until its range grows.
      if (hlsController) {
        hlsController.stopLoad();
        hlsController.startLoad(relative, true);
      }
    }
  }
  const generation = currentTranscode?.generation;
  await waitTimelineSeek(attempt, () => {
    if (currentTranscode?.generation !== generation) throw new Error('播放流已切换，请重新定位');
    if (player.error) throw new Error(player.error.message || '浏览器无法读取目标分片');
    return browserCanSeek(relative);
  }, TIMELINE_RANGE_TIMEOUT_MS, '播放列表同步超时，目标时间尚未就绪；已有缓存保留，可重试');
  assertTimelineSeek(attempt);
  player.currentTime = relative;
  await waitTimelineSeek(attempt, () => !player.seeking
    && Math.abs(player.currentTime - relative) < 0.5 && player.readyState >= 2,
  TIMELINE_RANGE_TIMEOUT_MS, '目标分片加载超时，已有缓存保留，可重试');
  try {
    await awaitTimelineSeek(attempt, player.play(), TIMELINE_RANGE_TIMEOUT_MS,
      '目标分片播放等待超时，已有缓存保留，可重试');
  } catch (error) {
    if (error?.name !== 'NotAllowedError') throw error;
    setStatus(`已定位到 ${formatMediaTime(attempt.target)}，请点击播放按钮继续。`, 'good');
    return;
  }
  assertTimelineSeek(attempt);
  transcodeWantsPlayback = true;
  setStatus(`已跳转到 ${formatMediaTime(attempt.target)}。`, 'good');
}

function seekTimelineTo(target) {
  if (actionBusy && !pendingTimelineSeek) return;
  const previousTask = timelineSeekTask;
  cancelTimelineSeek();
  const maximum = Number(currentTranscode?.durationSeconds) || Number($('timelineSeek').max) || 0;
  // Avoid turning a click at the right edge into an accidental ended event.
  const attempt = {target: Math.max(0, Math.min(target, Math.max(0, maximum - 0.25))),
    sessionId: currentTranscode?.sessionId || '', controller: new AbortController(),
    deadline: Date.now() + TIMELINE_SEEK_TIMEOUT_MS};
  pendingTimelineSeek = attempt;
  timelineSeekFailure = '';
  actionBusy = true;
  updateTimeline();
  updateActionButtons();
  setStatus(`正在定位到 ${formatMediaTime(attempt.target)}…`, 'warn');
  timelineSeekTask = (async () => {
    try {
      // Serialize generation-changing POSTs. A quick second click cancels the
      // old waits, then uses the state returned by the already-issued POST.
      await previousTask;
      await performTimelineSeek(attempt);
    } catch (error) {
      if (pendingTimelineSeek === attempt && error?.name !== 'AbortError') {
        timelineSeekFailure = `时间轴定位失败：${error.message}`;
        setStatus(timelineSeekFailure, 'bad');
      }
    } finally {
      if (pendingTimelineSeek === attempt) {
        pendingTimelineSeek = null;
        actionBusy = false;
        updateTimeline();
        updateActionButtons();
      }
    }
  })();
  return timelineSeekTask;
}

function setStatus(message, tone = '') {
  $('playStatus').textContent = message;
  $('playStatus').className = `play-status ${tone}`.trim();
}

function responseErrorMessage(data, status) {
  return data && typeof data.error === 'string' && data.error
    ? data.error
    : `HTTP ${status}`;
}

async function responseJson(response) {
  let data = {};
  try {
    data = await response.json();
  } catch {}
  if (!response.ok) throw new Error(responseErrorMessage(data, response.status));
  return data;
}

async function postJson(path, body, {timeoutMs = 0} = {}) {
  const controller = timeoutMs > 0 ? new AbortController() : null;
  const timer = controller ? setTimeout(() => controller.abort(), timeoutMs) : null;
  try {
    const response = await fetch(path, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(body),
      cache: 'no-store',
      ...(controller ? {signal: controller.signal} : {}),
    });
    return await responseJson(response);
  } catch (error) {
    if (controller?.signal.aborted) throw new Error('请求播放服务超时，已有缓存保留，可重试');
    throw error;
  } finally {
    if (timer) clearTimeout(timer);
  }
}

function makeButton(label, className, onClick) {
  const button = document.createElement('button');
  button.type = 'button';
  button.textContent = label;
  if (className) button.className = className;
  button.addEventListener('click', onClick);
  return button;
}

function showEmpty(root, title, message) {
  const shell = document.createElement('div');
  const strong = document.createElement('strong');
  shell.className = 'empty';
  strong.textContent = title;
  shell.append(strong, document.createTextNode(message));
  root.replaceChildren(shell);
}

function cancelHlsAttachAttempt() {
  const attempt = hlsAttachAttempt;
  if (!attempt) return;
  hlsAttachAttempt = null;
  attempt.cancel?.();
}

function destroyMediaSource({preserveTimelineSeek = false} = {}) {
  if (!preserveTimelineSeek) cancelTimelineSeek();
  timelineSeekFailure = '';
  const player = $('player');
  showPlayerControls();
  setPlayerSettingsOpen(false);
  tapePlayer.loading.show = false;
  cancelHlsAttachAttempt();
  if (hlsController) {
    try { hlsController.destroy(); } catch {}
    hlsController = null;
  }
  attachedPlaylist = '';
  directWebPlaybackToken = '';
  hlsRecoveryAttempts = 0;
  if (streamWaitingTimer) {
    clearTimeout(streamWaitingTimer);
    streamWaitingTimer = null;
  }
  player.pause();
  player.removeAttribute('src');
  player.setAttribute('preload', 'none');
  player.load();
  resetTimeline();
}

function forgetStoredPlayback() {
  try { sessionStorage.removeItem(DIRECT_SESSION_KEY); } catch {}
}

function directStreamToken(playback) {
  try {
    const url = new URL(playback?.stream || '', location.origin);
    if (url.origin !== location.origin || url.pathname !== '/api/tape/play') return '';
    const token = url.searchParams.get('token') || '';
    return TOKEN_PATTERN.test(token) ? token : '';
  } catch {
    return '';
  }
}

function readStoredPlayback() {
  try {
    const value = JSON.parse(sessionStorage.getItem(DIRECT_SESSION_KEY) || 'null');
    if (
      !value || value.expiresAt <= Date.now()
      || !TOKEN_PATTERN.test(String(value.releaseToken || ''))
      || !directStreamToken(value)
    ) {
      forgetStoredPlayback();
      return null;
    }
    return value;
  } catch {
    forgetStoredPlayback();
    return null;
  }
}

function persistPlayback(playback) {
  try { sessionStorage.setItem(DIRECT_SESSION_KEY, JSON.stringify(playback)); } catch {}
}

function forgetStoredTranscode() {
  try { sessionStorage.removeItem(TRANSCODE_SESSION_KEY); } catch {}
}

function readStoredTranscode() {
  try {
    const value = JSON.parse(sessionStorage.getItem(TRANSCODE_SESSION_KEY) || 'null');
    if (
      !value || value.expiresAt <= Date.now()
      || !SESSION_PATTERN.test(String(value.sessionId || ''))
      || !TOKEN_PATTERN.test(String(value.token || ''))
    ) {
      forgetStoredTranscode();
      return null;
    }
    return value;
  } catch {
    forgetStoredTranscode();
    return null;
  }
}

function persistTranscode(transcode) {
  if (!transcode?.sessionId || !transcode?.token) return;
  try {
    sessionStorage.setItem(TRANSCODE_SESSION_KEY, JSON.stringify({
      sessionId: transcode.sessionId,
      token: transcode.token,
      expiresAt: transcode.expiresAt || Date.now() + TRANSCODE_STORAGE_MS,
    }));
  } catch {}
}

function playbackFromServer(data) {
  const stream = new URL(
    `/api/tape/play?token=${encodeURIComponent(data.token)}`,
    location.origin,
  ).href;
  return {
    stream,
    releaseToken: data.release_token,
    filename: data.filename,
    path: data.path,
    size: data.size,
    mediaSerial: data.media_serial,
    player: data.player || 'web',
    preparation: data.preparation || '',
    infuseError: data.infuse_error || null,
    diskCache: data.disk_cache || {},
    expiresAt: Date.now() + Math.max(0, Number(data.expires_in_seconds) || 0) * 1000,
  };
}

function transcodeFromServer(data) {
  const audioTracks = Array.isArray(data.audio_tracks) ? data.audio_tracks : [];
  const subtitleTracks = Array.isArray(data.subtitle_tracks) ? data.subtitle_tracks : [];
  return {
    active: data.active === true,
    resumable: data.resumable === true,
    sessionId: String(data.session_id || ''),
    token: String(data.token || ''),
    scope: String(data.scope || accessScope),
    path: String(data.path || ''),
    filename: String(data.filename || '影片'),
    size: Number(data.size) || 0,
    status: String(data.status || 'queued'),
    playlistReady: data.playlist_ready === true,
    playlist: String(data.playlist || ''),
    sourceCachePercent: Number(data.source_cache_percent) || 0,
    sourceCacheKnown: data.source_cache_percent != null
      && Number.isFinite(Number(data.source_cache_percent)),
    durationSeconds: Number(data.duration_seconds) || 0,
    generatedDurationSeconds: Number(data.generated_duration_seconds) || 0,
    timelineOffsetSeconds: Number(data.timeline_offset_seconds) || 0,
    generation: Number.isInteger(data.generation) ? data.generation : 0,
    trackSelectionReady: data.track_selection_ready === true,
    trackSelectionConfirmed: data.track_selection_confirmed === true,
    trackSelectionConfigurable: data.track_selection_configurable === true,
    audioTracks,
    subtitleTracks,
    selectedAudioTrack: Number.isInteger(data.selected_audio_track)
      ? data.selected_audio_track : -1,
    selectedSubtitleTrack: Number.isInteger(data.selected_subtitle_track)
      ? data.selected_subtitle_track : -1,
    deliveryMode: String(data.delivery_mode || 'gpu-transcode'),
    forceGpu: data.force_gpu === true,
    videoBitrate: Number(data.video_bitrate) || 0,
    audioBitrate: Number(data.audio_bitrate) || 0,
    error: String(data.error || ''),
    expiresAt: Date.now() + TRANSCODE_STORAGE_MS,
  };
}

function isLanRemux(transcode = currentTranscode) {
  return transcode?.deliveryMode === 'lan-remux';
}

function deliveryProcessLabel(transcode = currentTranscode) {
  return isLanRemux(transcode) ? '原码流封装' : 'GPU 转码';
}

function hlsFatalCodecUnsupported(data) {
  const detail = String(data?.details || '');
  return new Set([
    'manifestIncompatibleCodecsError',
    'levelIncompatibleCodecsError',
    'bufferAddCodecError',
    'bufferIncompatibleCodecsError',
  ]).has(detail);
}

async function fallbackLanRemuxToGpu(errorData, {nativeUnsupported = false} = {}) {
  // A native video error and the pending play() promise can report the same
  // failed remux at different times. Join the in-flight switch before reading
  // mutable currentTranscode/attachedPlaylist state changed by that switch.
  if (lanRemuxGpuFallbackPromise) return lanRemuxGpuFallbackPromise;
  const session = currentTranscode;
  const unsupported = nativeUnsupported
    ? activeLanRemuxPlaybackIsUnsupported(errorData)
    : hlsFatalCodecUnsupported(errorData);
  if (
    accessScope !== 'lan' || !session?.resumable || !isLanRemux(session)
    || session.forceGpu || !unsupported
  ) return false;
  const fallbackKey = session.sessionId;
  if (lanRemuxGpuFallbackSessions.has(fallbackKey)) return false;
  lanRemuxGpuFallbackSessions.add(fallbackKey);
  const fallbackPromise = Promise.resolve().then(async () => {
    transcodeWantsPlayback = true;
    destroyMediaSource();
    setStatus(
      '浏览器不支持当前原码流封装，正在保留源影片缓存并切换飞牛 GPU 兼容播放…',
      'warn',
    );
    try {
      const data = await postJson('/api/tape/transcode-start', {
        path: session.path,
        force_gpu: true,
      });
      showTranscodeSession(data.transcode, {announce: false});
      setStatus('源影片缓存已保留，正在生成浏览器兼容的 GPU 播放流…', 'warn');
      return true;
    } catch (error) {
      // A transient backend rejection must not permanently suppress retries
      // for this same session.
      lanRemuxGpuFallbackSessions.delete(fallbackKey);
      setStatus(`自动切换 GPU 兼容播放失败：${error.message}`, 'bad');
      return false;
    }
  });
  lanRemuxGpuFallbackPromise = fallbackPromise;
  try {
    return await fallbackPromise;
  } finally {
    if (lanRemuxGpuFallbackPromise === fallbackPromise) {
      lanRemuxGpuFallbackPromise = null;
    }
  }
}

function escapeArtplayerText(value) {
  return String(value ?? '').replace(/[&<>"']/g, character => ({
    '&': '&amp;',
    '<': '&lt;',
    '>': '&gt;',
    '"': '&quot;',
    "'": '&#39;',
  })[character]);
}

function removeArtplayerTrackSetting(name) {
  if (tapePlayer.setting.find(name)) tapePlayer.setting.remove(name);
}

function updateArtplayerTrackSetting({
  name,
  label,
  select,
  tracks,
}) {
  const selectedLabel = select.selectedOptions[0]?.textContent || '无';
  const selector = tracks.map(track => ({
    name: `${name}-${track.value}`,
    value: String(track.value),
    html: escapeArtplayerText(track.label),
    default: String(track.value) === String(select.value),
  }));
  if (!selector.length) {
    removeArtplayerTrackSetting(name);
    return;
  }
  tapePlayer.setting.update({
    name,
    html: label,
    tooltip: escapeArtplayerText(selectedLabel),
    selector,
    onSelect(item) {
      select.value = String(item.value);
      select.dispatchEvent(new Event('change', {bubbles: true}));
      return item.html;
    },
  });
}

function syncArtplayerTrackSettings(transcode) {
  if (!transcode?.trackSelectionReady || !transcode.trackSelectionConfigurable) {
    removeArtplayerTrackSetting('tape-audio-track');
    removeArtplayerTrackSetting('tape-subtitle-track');
    return;
  }
  const audio = $('audioTrack');
  const subtitle = $('subtitleTrack');
  updateArtplayerTrackSetting({
    name: 'tape-audio-track',
    label: '音轨',
    select: audio,
    tracks: Array.from(audio.options).map(option => ({
      value: option.value,
      label: option.textContent || option.value,
    })),
  });
  updateArtplayerTrackSetting({
    name: 'tape-subtitle-track',
    label: '字幕',
    select: subtitle,
    tracks: Array.from(subtitle.options)
      .filter(option => !option.disabled)
      .map(option => ({
        value: option.value,
        label: option.textContent || option.value,
      })),
  });
}

function renderTrackSelectors(transcode) {
  const root = $('trackControls');
  if (!transcode?.trackSelectionReady) {
    root.hidden = true;
    syncArtplayerTrackSettings(null);
    if (!playerHasSource()) setPlayerSettingsOpen(false);
    updatePlayerControls();
    return;
  }
  root.hidden = false;
  const audio = $('audioTrack');
  const subtitle = $('subtitleTrack');
  const signature = JSON.stringify({
    sessionId: transcode.sessionId,
    audio: transcode.audioTracks,
    subtitle: transcode.subtitleTracks,
  });
  const trackSetChanged = signature !== trackSignature;
  if (trackSetChanged) {
    trackSignature = signature;
    audio.replaceChildren();
    for (const track of transcode.audioTracks) {
      const option = document.createElement('option');
      option.value = String(track.track);
      option.textContent = String(track.label || `音轨 ${Number(track.track) + 1}`);
      audio.append(option);
    }
    if (!transcode.audioTracks.length) {
      const option = document.createElement('option');
      option.value = '-1';
      option.textContent = '无音轨';
      audio.append(option);
    }
    subtitle.replaceChildren();
    const off = document.createElement('option');
    off.value = '-1';
    off.textContent = '关闭字幕';
    subtitle.append(off);
    for (const track of transcode.subtitleTracks) {
      const option = document.createElement('option');
      option.value = String(track.track);
      option.textContent = String(track.label || `字幕 ${Number(track.track) + 1}`);
      option.disabled = track.selectable !== true;
      subtitle.append(option);
    }
    audio.value = String(transcode.selectedAudioTrack);
    subtitle.value = String(transcode.selectedSubtitleTrack);
  } else if (!transcode.trackSelectionConfigurable) {
    audio.value = String(transcode.selectedAudioTrack);
    subtitle.value = String(transcode.selectedSubtitleTrack);
  }
  audio.disabled = !transcode.trackSelectionConfigurable;
  subtitle.disabled = !transcode.trackSelectionConfigurable;
  $('trackHint').textContent = transcode.trackSelectionConfigurable
    ? transcode.status === 'selecting'
      ? '请选择音轨和字幕，然后点击“按所选轨道开始播放”。需要叠加位图字幕时可能回退 GPU 转码。'
      : '播放中可直接切换音轨或字幕；飞牛会从当前时间点重建播放流，源影片缓存继续保留。'
    : transcode.status === 'switching'
      ? '正在从当前时间点切换音轨、字幕或播放位置…'
      : `当前播放：${audio.selectedOptions[0]?.textContent || '无音轨'}；${subtitle.selectedOptions[0]?.textContent || '关闭字幕'}。`;
  syncArtplayerTrackSettings(transcode);
  updatePlayerControls();
  if (trackSetChanged && transcode.status === 'selecting') {
    setPlayerSettingsOpen(true);
  }
}

function cacheSummary(cache) {
  const percent = Number(cache?.cached_percent);
  if (cache?.status === 'complete' || percent >= 100) return '飞牛临时缓存已完成 100%';
  if (Number.isFinite(percent)) {
    return `正在连续缓存到飞牛：${percent.toFixed(percent >= 10 ? 0 : 1)}%`;
  }
  return '飞牛临时缓存正在运行';
}

function progressNumber(value) {
  return value != null && value !== '' && Number.isFinite(Number(value))
    ? Math.max(0, Number(value)) : null;
}

function sourceCacheProgressState({playback, pending, transcode, preparing = false} = {}) {
  if (!playback && !pending && !transcode && !preparing) return null;
  const cache = playback?.diskCache || pending?.disk_cache || {};
  if (!transcode && cache.enabled === false) return null;
  const size = progressNumber(transcode?.size ?? cache.size ?? playback?.size ?? pending?.size);
  const cached = transcode ? null : progressNumber(cache.cached_bytes);
  const reported = transcode
    ? (transcode.sourceCacheKnown ? progressNumber(transcode.sourceCachePercent) : null)
    : progressNumber(cache.cached_percent);
  // cached_bytes is the sum of cached ranges, not the tape's current seek position.
  const percent = cached !== null && size > 0
    ? Math.min(100, cached / size * 100)
    : reported !== null ? Math.min(100, reported) : cache.status === 'complete' ? 100 : null;
  const done = percent === 100;
  const failed = cache.status === 'failed';
  const reclaimed = cache.status === 'reclaimed';
  const stopped = pending?.cancel_requested || cache.status === 'stopped'
    || (!done && ['failed', 'stopped'].includes(transcode?.status));
  const amount = cached !== null && size > 0
    ? `${formatBytes(Math.min(size, cached))} / ${formatBytes(size)}`
    : percent !== null && size > 0
      ? `${done ? '' : '约 '}${formatBytes(size * percent / 100)} / ${formatBytes(size)}`
      : size > 0 ? `总量 ${formatBytes(size)}` : '等待容量信息';
  return {
    label: '磁带 → 飞牛缓存', percent, amount,
    state: failed ? '缓存失败' : reclaimed ? '缓存已回收' : stopped ? '缓存已暂停'
      : done ? '缓存完成' : cache.status === 'seeking' ? '磁带寻道中'
        : percent === null ? '正在寻道或准备缓存' : '正在缓存',
    tone: failed ? 'bad' : done ? 'good' : '',
    waiting: percent === null && !failed && !stopped && !reclaimed,
  };
}

function streamBuildProgressState(transcode) {
  if (!transcode) return null;
  const duration = progressNumber(transcode.durationSeconds) || 0;
  const offset = Math.min(duration, progressNumber(transcode.timelineOffsetSeconds) || 0);
  const end = Math.min(duration, progressNumber(transcode.generatedDurationSeconds) || 0);
  const span = duration - offset;
  // A seek creates a new output interval; earlier movie time is not generated data.
  const percent = span > 0 ? Math.max(0, end - offset) / span * 100 : null;
  const failed = transcode.status === 'failed', stopped = transcode.status === 'stopped';
  const complete = transcode.status === 'complete' && percent === 100;
  const states = {queued: '等待开始', preparing: '准备中', 'caching-iso': '等待源影片缓存',
    probing: '分析音轨与字幕', selecting: '等待确认轨道', switching: '正在切换播放位置',
    transcoding: '正在生成', ready: '已可播放，继续生成', complete: '生成完成',
    failed: '生成失败', stopped: '已停止'};
  return {
    label: `${isLanRemux(transcode) ? '网页原码流封装' : '网页 GPU 转码'}${offset > 0 ? `（从 ${formatMediaTime(offset)} 起）` : ''}`,
    percent, amount: duration > 0 ? `已生成 ${formatMediaTime(offset)}–${formatMediaTime(Math.max(offset, end))} / 全片 ${formatMediaTime(duration)}` : '等待影片时长',
    state: states[transcode.status] || '准备中',
    tone: failed ? 'bad' : complete ? 'good' : '',
    waiting: percent === null && !failed && !stopped,
  };
}

function renderBufferProgress(prefix, progress) {
  const section = $(prefix + 'Progress');
  if (!section) return; // Old tabs remain compatible during the static rollout.
  section.hidden = !progress;
  if (!progress) return;
  section.dataset.tone = progress.tone;
  $(prefix + 'Label').textContent = progress.label;
  $(prefix + 'State').textContent = progress.state;
  $(prefix + 'Amount').textContent = progress.amount;
  const track = $(prefix + 'Track'), known = progress.percent !== null;
  const percentText = known
    ? `${progress.percent >= 100 ? '100' : Math.min(99.9, progress.percent).toFixed(1)}%` : '—';
  $(prefix + 'Percent').textContent = percentText;
  $(prefix + 'Bar').style.transform = `scaleX(${known ? progress.percent / 100 : 0})`;
  track.dataset.indeterminate = String(progress.waiting);
  track.setAttribute('aria-label', progress.label);
  track.setAttribute('aria-valuetext', `${progress.state} · ${percentText} · ${progress.amount}`);
  if (known) track.setAttribute('aria-valuenow', String(progress.percent));
  else track.removeAttribute('aria-valuenow');
}

function updatePlaybackProgress() {
  const panel = $('playbackProgress');
  if (!panel) return;
  const cache = sourceCacheProgressState({playback: lastPlayback, pending: pendingPlayback,
    transcode: currentTranscode, preparing: Boolean(actionBusy && selected)});
  const stream = streamBuildProgressState(currentTranscode);
  renderBufferProgress('sourceCache', cache);
  renderBufferProgress('streamBuild', stream);
  panel.hidden = !cache && !stream;
}

function updateActionButtons() {
  const supported = MEDIA_EXTENSIONS.has(extension(selected?.name || ''));
  const transcodeFailed = currentTranscode?.status === 'failed';
  const transcodeBusy = Boolean(
    currentTranscode && !['failed', 'stopped'].includes(currentTranscode.status),
  );
  const selectingTracks = currentTranscode?.status === 'selecting';
  const directBusy = Boolean(pendingPlayback);
  $('webPlay').disabled = Boolean(
    actionBusy || !playbackAllowed || !supported || directBusy || transcodeFailed
    || (!transcodeAllowed && !(directAllowed && DIRECT_WEB_EXTENSIONS.has(extension(selected?.name || ''))))
    || (transcodeBusy && !currentTranscode.playlistReady && !selectingTracks),
  );
  $('webPlay').textContent = selectingTracks
    ? '按所选轨道开始播放'
    : currentTranscode?.status === 'switching'
      ? '正在切换播放流…'
    : currentTranscode?.playlistReady
      ? '重新打开网页播放'
      : currentTranscode
        ? '正在准备音轨与字幕…'
        : '网页播放';
  $('infusePlay').disabled = Boolean(
    actionBusy || !directAllowed || !supported || transcodeBusy || directBusy,
  );
  $('copyLink').disabled = Boolean(
    actionBusy || !directAllowed || !lastPlayback || transcodeBusy,
  );
  const releasable = Boolean(
    lastPlayback || pendingPlayback?.cancellable || currentTranscode?.resumable,
  );
  $('releasePlayback').disabled = (actionBusy && !infuseOpening && !pendingTimelineSeek) || !releasable;
  $('releasePlayback').textContent = pendingPlayback?.cancellable
    ? '取消播放准备'
    : '结束播放并释放缓存';
  updatePlaybackProgress();
  updatePlayerControls();
}

function setSelection(entry) {
  selected = entry;
  if (!currentTranscode) {
    $('trackControls').hidden = true;
    trackSignature = '';
  }
  const ext = extension(entry?.name || '');
  $('selectionName').textContent = entry?.name || '尚未选择媒体文件';
  $('selectionMeta').textContent = entry
    ? `${entry.path} · ${formatBytes(entry.size)} · ${ext ? ext.toUpperCase() : '未知格式'}`
    : '从右侧目录中选择一个文件。';
  updateActionButtons();
}

function clearDirectPlayback({forget = true} = {}) {
  destroyMediaSource();
  if (forget) {
    lastPlayback = null;
    forgetStoredPlayback();
  }
  updateActionButtons();
}

function selectFile(entry) {
  const previousRelease = lastPlayback?.releaseToken;
  pendingPlayback = null;
  clearDirectPlayback();
  if (previousRelease) releasePlaybackCache(previousRelease).catch(() => {});
  setSelection(entry);
  const ext = extension(entry.name);
  if (!MEDIA_EXTENSIONS.has(ext)) {
    setStatus('该格式未列入安全播放类型，可返回归档中心下载。', 'warn');
  } else if (!directAllowed) {
    setStatus('公网播放将由飞牛 GPU 压缩为 8 Mbps 以下的私有 HLS 流。', 'good');
  } else if (DIRECT_WEB_EXTENSIONS.has(ext)) {
    setStatus('可优先原始网页播放；如编码不兼容，飞牛会生成浏览器兼容流。', 'good');
  } else {
    setStatus('局域网会优先无损封装为浏览器兼容流，必要时再回退 GPU 转码；也可用 Infuse 原始播放。', 'good');
  }
}

function renderBreadcrumbs(items) {
  const root = $('breadcrumbs');
  root.replaceChildren();
  items.forEach((item, index) => {
    if (index) {
      const separator = document.createElement('span');
      separator.className = 'crumb-sep';
      separator.textContent = '/';
      root.append(separator);
    }
    root.append(makeButton(item.name, 'crumb', () => loadDirectory(item.path)));
  });
}

function renderEntries(data) {
  const root = $('fileList');
  root.replaceChildren();
  const head = document.createElement('div');
  head.className = 'row head';
  ['名称', '大小', '类型'].forEach(text => {
    const node = document.createElement('div');
    node.textContent = text;
    head.append(node);
  });
  root.append(head);
  if (!data.entries.length) {
    showEmpty(root, '此目录为空', '没有可显示的文件。');
    return;
  }
  for (const entry of data.entries) {
    const row = document.createElement('div');
    row.className = 'row';
    const first = document.createElement('div');
    first.className = 'entry';
    const icon = document.createElement('span');
    icon.className = 'icon';
    icon.textContent = entry.type === 'directory' ? 'DIR' : 'FILE';
    first.append(icon);
    if (entry.type === 'directory') {
      first.append(makeButton(entry.name, '', () => loadDirectory(entry.path)));
    } else {
      const supported = MEDIA_EXTENSIONS.has(extension(entry.name));
      const file = makeButton(
        entry.name,
        supported ? 'file-select' : 'unsupported',
        () => { if (supported) selectFile(entry); },
      );
      if (!supported) {
        file.disabled = true;
        file.title = '非媒体文件';
      }
      first.append(file);
    }
    const size = document.createElement('div');
    size.className = 'size';
    size.textContent = entry.type === 'directory' ? '—' : formatBytes(entry.size);
    const kind = document.createElement('div');
    kind.className = 'kind';
    kind.textContent = entry.type === 'directory'
      ? '文件夹'
      : MEDIA_EXTENSIONS.has(extension(entry.name)) ? '媒体' : '其他文件';
    row.append(first, size, kind);
    root.append(row);
  }
  if (data.truncated) {
    const note = document.createElement('div');
    note.className = 'empty';
    note.textContent = '当前目录项目过多，只显示前 1000 项。';
    root.append(note);
  }
}

function legacyCopyText(text) {
  const previous = document.activeElement;
  const field = document.createElement('textarea');
  field.value = text;
  field.readOnly = true;
  field.setAttribute('aria-hidden', 'true');
  field.style.cssText = 'position:fixed;left:-10000px;top:0;width:1px;height:1px;opacity:0;';
  document.body.append(field);
  field.focus();
  field.select();
  field.setSelectionRange(0, field.value.length);
  let copied = false;
  try { copied = document.execCommand('copy'); } catch {}
  field.remove();
  if (previous && typeof previous.focus === 'function') previous.focus();
  return copied;
}

async function copyPlaybackText(text) {
  if (
    window.isSecureContext && navigator.clipboard
    && typeof navigator.clipboard.writeText === 'function'
  ) {
    try {
      await navigator.clipboard.writeText(text);
      return 'modern';
    } catch {}
  }
  if (legacyCopyText(text)) return 'legacy';
  window.prompt('浏览器阻止了自动复制，请手动复制播放链接：', text);
  return 'manual';
}

async function releasePlaybackCache(releaseToken) {
  if (!releaseToken) return {cache_released: true};
  return postJson('/api/tape/playback-release', {release_token: releaseToken});
}

function directPlaybackIsUnsupported(error, player = $('player')) {
  if (error?.name === 'NotSupportedError') return true;
  if (Number(player?.error?.code) === 4) return true;
  const message = `${error?.message || ''} ${player?.error?.message || ''}`.toLowerCase();
  return message.includes('no supported sources')
    || message.includes('not supported')
    || message.includes('unsupported source');
}

function activeLanRemuxPlaybackIsUnsupported(error, player = $('player')) {
  const session = currentTranscode;
  if (
    accessScope !== 'lan' || !transcodeWantsPlayback || !session?.resumable
    || !session.playlistReady || !isLanRemux(session) || session.forceGpu
    || !directPlaybackIsUnsupported(error, player)
  ) return false;
  try {
    return Boolean(
      attachedPlaylist
      && attachedPlaylist === new URL(session.playlist, location.origin).href
    );
  } catch {
    return false;
  }
}

function isDirectWebPlaybackActive(playback = lastPlayback) {
  const token = directStreamToken(playback);
  return Boolean(
    token && token === directWebPlaybackToken
    && !currentTranscode && attachedPlaylist === playback.stream,
  );
}

function shouldAttemptDirectWebPlayback(entry = selected) {
  const ext = extension(entry?.name || '');
  return Boolean(
    directAllowed && DIRECT_WEB_EXTENSIONS.has(ext)
    && !directCompatibilityFallbackPaths.has(String(entry?.path || '')),
  );
}

async function fallbackDirectPlaybackToTranscode(error) {
  if (directCompatibilityFallbackPromise) return directCompatibilityFallbackPromise;
  const playback = lastPlayback;
  if (!playback || !isDirectWebPlaybackActive(playback) || !transcodeAllowed) {
    throw error || new Error('浏览器不支持该原始媒体格式');
  }
  const entry = selected && selected.path === playback.path
    ? {...selected}
    : {name: playback.filename, path: playback.path, size: playback.size, type: 'file'};
  directCompatibilityFallbackPaths.add(String(entry.path || ''));
  directCompatibilityFallbackPromise = (async () => {
    const wasBusy = actionBusy;
    actionBusy = true;
    updateActionButtons();
    try {
      setStatus('浏览器不支持原始码流，正在释放原始播放会话并自动切换兼容播放…', 'warn');
      destroyMediaSource();
      await releasePlaybackCache(playback.releaseToken);
      lastPlayback = null;
      forgetStoredPlayback();
      if (directPollTimer) {
        clearInterval(directPollTimer);
        directPollTimer = null;
      }
      setSelection(entry);
      transcodeWantsPlayback = true;
      const transcode = await issueTranscode();
      if (transcode.playlistReady) {
        await attachTranscodePlayback(transcode, {autoplay: true});
      } else {
        setStatus('原始播放会话已释放，正在准备浏览器兼容播放流…', 'warn');
      }
      return transcode;
    } catch (fallbackError) {
      if (lastPlayback === playback) {
        directCompatibilityFallbackPaths.delete(String(entry.path || ''));
      }
      throw fallbackError;
    } finally {
      actionBusy = wasBusy;
      updateActionButtons();
    }
  })();
  try {
    return await directCompatibilityFallbackPromise;
  } finally {
    directCompatibilityFallbackPromise = null;
  }
}

async function recoverPlaybackSession() {
  const stored = readStoredPlayback();
  const body = {};
  if (stored) {
    body.token = directStreamToken(stored);
    body.release_token = stored.releaseToken;
  }
  let data;
  try {
    data = await postJson('/api/tape/playback-session', body);
  } catch (error) {
    if (!stored) throw error;
    forgetStoredPlayback();
    data = await postJson('/api/tape/playback-session', {});
  }
  if (stored && data.playback?.active && !data.playback?.resumable) {
    forgetStoredPlayback();
    data = await postJson('/api/tape/playback-session', {});
  }
  return data.playback || {active: false, resumable: false};
}

function showRecoveredPlayback(data, {announce = true} = {}) {
  const playback = playbackFromServer(data);
  pendingPlayback = null;
  lastPlayback = playback;
  persistPlayback(playback);
  setSelection({
    name: playback.filename,
    path: playback.path,
    size: playback.size,
    type: 'file',
  });
  $('mediaSerial').textContent = playback.mediaSerial || '当前已挂载磁带';
  $('refresh').disabled = true;
  $('refresh').textContent = '播放中';
  $('breadcrumbs').replaceChildren(Object.assign(document.createElement('span'), {
    className: 'selection-label',
    textContent: '当前播放会话',
  }));
  const summary = cacheSummary(playback.diskCache);
  showEmpty(
    $('fileList'),
    '播放会话仍在运行',
    `${playback.filename} · ${summary}。目录浏览保持暂停，但可以重新打开 Infuse 或结束播放。`,
  );
  if (announce && !actionBusy) {
    setStatus(playback.infuseError
      ? `Infuse 播放出错：${infuseErrorMessage(playback.infuseError)}。缓存已保留，可重试或手动结束。`
      : `已恢复当前播放会话：${summary}。`, playback.infuseError ? 'bad' : 'good');
  }
  updateActionButtons();
  startDirectPolling();
}

function showPreparingPlayback(data, {announce = true} = {}) {
  lastPlayback = null;
  forgetStoredPlayback();
  pendingPlayback = data;
  const own = data.cancellable === true;
  const name = data.filename || '影片';
  if (data.path) {
    setSelection({name, path: data.path, size: data.size || 0, type: 'file'});
  } else {
    setSelection(null);
  }
  $('mediaSerial').textContent = data.media_serial || '正在准备…';
  $('refresh').disabled = true;
  $('refresh').textContent = data.cancel_requested ? '取消中' : '准备中';
  $('breadcrumbs').replaceChildren(Object.assign(document.createElement('span'), {
    className: 'selection-label',
    textContent: '播放准备会话',
  }));
  showEmpty(
    $('fileList'),
    data.cancel_requested ? '正在取消播放准备' : '正在准备播放链接',
    `${name}正在从磁带读取启动所需区间。切换页面不会丢失进度。`,
  );
  if (announce && !actionBusy) {
    setStatus(
      data.cancel_requested
        ? '已请求取消；当前读带步骤结束后会释放磁带和目录锁。'
        : '影片仍在准备中；可以停留等待，也可点击“取消播放准备”。',
      'warn',
    );
  }
  if (!own) pendingPlayback.cancellable = false;
  updateActionButtons();
  startDirectPolling();
}

function showUnrecoverablePlayback(data) {
  lastPlayback = null;
  pendingPlayback = data;
  forgetStoredPlayback();
  const cache = data.disk_cache || {};
  $('mediaSerial').textContent = '播放会话进行中';
  $('refresh').disabled = true;
  $('refresh').textContent = data.cooling_down ? '释放中' : '播放中';
  showEmpty(
    $('fileList'),
    data.cooling_down ? '播放读取正在结束' : '目录浏览已暂停',
    data.cooling_down
      ? '磁带和目录锁释放后，本页会自动恢复目录。'
      : `${cache.filename || '另一客户端的影片'}正在播放或缓存。`,
  );
  setStatus(data.message || '检测到另一个播放会话，当前浏览器不能接管。', 'warn');
  updateActionButtons();
  startDirectPolling();
}

function startDirectPolling() {
  if (directPollTimer) return;
  directPollTimer = setInterval(async () => {
    if (document.hidden || actionBusy || currentTranscode || (!lastPlayback && !pendingPlayback)) return;
    try {
      const data = await recoverPlaybackSession();
      if (data.active && data.resumable) {
        showRecoveredPlayback(data, {announce: Boolean(pendingPlayback)});
        $('selectionMeta').textContent = `${lastPlayback.path} · ${formatBytes(lastPlayback.size)} · ${cacheSummary(lastPlayback.diskCache)}`;
      } else if (data.active && data.preparing) {
        showPreparingPlayback(data, {announce: false});
      } else if (data.active) {
        showUnrecoverablePlayback(data);
      } else {
        clearInterval(directPollTimer);
        directPollTimer = null;
        lastPlayback = null;
        pendingPlayback = null;
        forgetStoredPlayback();
        await loadDirectory('');
        setStatus('播放会话已结束，可以重新选择影片。', 'good');
      }
    } catch {}
  }, 2000);
}

async function cancelPlaybackPreparation() {
  if (!pendingPlayback?.cancellable) return;
  actionBusy = true;
  updateActionButtons();
  setStatus('正在请求取消播放准备…', 'warn');
  try {
    const result = await postJson('/api/tape/playback-cancel', {});
    if (result.cancel_requested) {
      pendingPlayback.cancel_requested = true;
      $('refresh').textContent = '取消中';
      setStatus('已请求取消；当前读带步骤结束后会释放磁带和目录锁。', 'warn');
      startDirectPolling();
    } else {
      pendingPlayback = null;
      await loadDirectory('');
    }
  } catch (error) {
    setStatus(`取消播放准备失败：${error.message}`, 'bad');
  } finally {
    actionBusy = false;
    updateActionButtons();
  }
}

async function recoverTranscodeSession() {
  const stored = readStoredTranscode();
  const body = stored
    ? {session_id: stored.sessionId, token: stored.token}
    : {};
  let data;
  try {
    data = await postJson('/api/tape/transcode-session', body);
  } catch (error) {
    if (!stored) throw error;
    forgetStoredTranscode();
    data = await postJson('/api/tape/transcode-session', {});
  }
  return data.transcode || {active: false, resumable: false};
}

function transcodeProgressMessage(transcode) {
  const remux = isLanRemux(transcode);
  if (transcode.status === 'queued' || transcode.status === 'preparing') {
    return remux
      ? '正在建立飞牛临时缓存并准备原码流封装（不转码视频）…'
      : '正在建立飞牛临时缓存并检查 GPU 转码器…';
  }
  if (transcode.status === 'caching-iso') {
    return `ISO 正在从磁带顺序缓存到飞牛：${transcode.sourceCachePercent.toFixed(1)}%；完整后分析音轨与字幕。`;
  }
  if (transcode.status === 'probing') {
    return '源影片已就绪，正在分析时长、音轨和字幕…';
  }
  if (transcode.status === 'selecting') {
    return '音轨与字幕已识别；请选择后点击“按所选轨道开始播放”。';
  }
  if (transcode.status === 'switching') {
    return `正在从 ${formatMediaTime(transcode.timelineOffsetSeconds)} 重新建立所选音轨与字幕的播放流…`;
  }
  if (transcode.status === 'transcoding') {
    return remux
      ? `飞牛正在进行原码流封装（无视频转码）；源影片缓存 ${transcode.sourceCachePercent.toFixed(1)}%。`
      : `飞牛 GPU 正在生成网页播放流；源影片缓存 ${transcode.sourceCachePercent.toFixed(1)}%。`;
  }
  if (transcode.status === 'ready') {
    return remux
      ? '原码流封装已就绪（无视频转码），后台仍会继续顺序缓存并封装整部影片。'
      : 'GPU 转码流已就绪，后台仍会继续顺序缓存并转码整部影片。';
  }
  if (transcode.status === 'complete') {
    return remux
      ? '整部影片的原码流封装已完成，可直接拖动进度播放。'
      : '整部影片的 GPU 转码流已完成，可直接拖动进度播放。';
  }
  if (transcode.status === 'failed') {
    return `${deliveryProcessLabel(transcode)}失败：${transcode.error || '未返回详细原因'}`;
  }
  return '网页播放流正在结束并回收临时空间…';
}

async function attachTranscodePlayback(
  transcode,
  {autoplay = true, forceReload = false, seekAttempt = null} = {},
) {
  if (!transcode?.playlistReady || !transcode.playlist) return;
  const attachWasLanRemux = isLanRemux(transcode);
  const attachSessionId = String(transcode.sessionId || '');
  const fallbackHandledThisAttach = () => Boolean(
    attachWasLanRemux && attachSessionId
    && lanRemuxGpuFallbackSessions.has(attachSessionId)
  );
  const joinFallbackForThisAttach = async () => {
    if (lanRemuxGpuFallbackPromise) {
      if (await lanRemuxGpuFallbackPromise) return true;
    }
    return fallbackHandledThisAttach();
  };
  const playlist = new URL(transcode.playlist, location.origin).href;
  const player = $('player');
  const resumePosition = forceReload && Number.isFinite(player.currentTime)
    ? Math.max(0, player.currentTime)
    : 0;
  const reusableAttach = hlsAttachAttempt
    && hlsAttachAttempt.playlist === playlist
    && !hlsAttachAttempt.settled;
  if (reusableAttach) {
    const existingAttempt = hlsAttachAttempt;
    try {
      const ready = await existingAttempt.promise;
      if (
        !ready || hlsAttachAttempt !== existingAttempt
        || hlsController !== existingAttempt.controller
      ) {
        if (await joinFallbackForThisAttach()) return;
        return;
      }
      // The owner of this shared attempt performs the single autoplay call.
      // A force-reload click that joined while startup was pending must not
      // issue a second play() or tear down the now-ready MediaSource.
      return;
    } catch (error) {
      if (await joinFallbackForThisAttach()) return;
      throw error;
    }
  } else if (forceReload || attachedPlaylist !== playlist) {
    destroyMediaSource({preserveTimelineSeek: Boolean(seekAttempt)});
    availableDuration = Number(transcode.generatedDurationSeconds) || 0;
    updateTimeline();
    attachedPlaylist = playlist;
    if (window.Hls && window.Hls.isSupported()) {
      let mediaAttached = false;
      let manifestParsed = false;
      const controller = new window.Hls({
        // FFmpeg generates this EVENT playlist much faster than real time.
        // Keep the controllable MSE client on the movie timeline instead of
        // letting Safari's native HLS implementation chase the moving edge.
        startPosition: resumePosition,
        lowLatencyMode: false,
        maxLiveSyncPlaybackRate: 1,
        maxBufferLength: 60,
        maxMaxBufferLength: 180,
        backBufferLength: 120,
        startFragPrefetch: true,
      });
      const attempt = {
        id: ++hlsAttachAttemptSequence,
        playlist,
        controller,
        settled: false,
        cancelled: false,
        timer: null,
        resolve: null,
        reject: null,
        promise: null,
        cancel: null,
      };
      attempt.promise = new Promise((resolve, reject) => {
        attempt.resolve = resolve;
        attempt.reject = reject;
      });
      const isActiveAttach = () => Boolean(
        hlsAttachAttempt?.id === attempt.id
        && hlsController === controller
        && !attempt.cancelled
      );
      const loadPlaylist = () => {
        if (!isActiveAttach()) return;
        controller.loadSource(playlist);
      };
      const clearPlaybackReadyTimer = () => {
        if (attempt.timer) clearTimeout(attempt.timer);
        attempt.timer = null;
      };
      const settlePlaybackReady = (ready, failure = null) => {
        if (attempt.settled) return;
        attempt.settled = true;
        clearPlaybackReadyTimer();
        if (failure) attempt.reject?.(failure);
        else attempt.resolve?.(Boolean(ready));
      };
      attempt.cancel = () => {
        attempt.cancelled = true;
        settlePlaybackReady(false);
      };
      hlsAttachAttempt = attempt;
      hlsController = controller;
      const resolvePlaybackReady = () => {
        if (!isActiveAttach() || !mediaAttached || !manifestParsed) return;
        settlePlaybackReady(true);
      };
      const failHlsPlayback = (message, {announce = true} = {}) => {
        if (!isActiveAttach()) return;
        const failure = message instanceof Error ? message : new Error(String(message));
        settlePlaybackReady(false, failure);
        hlsAttachAttempt = null;
        if (hlsController === controller) {
          hlsController = null;
          attachedPlaylist = '';
          try { controller.destroy(); } catch {}
        }
        if (announce) {
          setStatus(`${failure.message}；可立即点击“重新打开网页播放”恢复。`, 'bad');
        }
        updatePlayerControls();
      };
      controller.on(window.Hls.Events.LEVEL_UPDATED, (_event, data) => {
        if (!isActiveAttach()) return;
        const generated = Number(data?.details?.totalduration) || 0;
        const absoluteGenerated = timelineOffset() + generated;
        if (absoluteGenerated > availableDuration) availableDuration = absoluteGenerated;
        updateTimeline();
      });
      controller.on(window.Hls.Events.FRAG_LOADED, () => {
        if (!isActiveAttach()) return;
        hlsRecoveryAttempts = 0;
      });
      controller.once(window.Hls.Events.MEDIA_ATTACHED, () => {
        if (!isActiveAttach()) return;
        mediaAttached = true;
        loadPlaylist();
        resolvePlaybackReady();
      });
      controller.once(window.Hls.Events.MANIFEST_PARSED, () => {
        if (!isActiveAttach()) return;
        manifestParsed = true;
        resolvePlaybackReady();
      });
      controller.once(window.Hls.Events.FRAG_BUFFERED, () => {
        if (!isActiveAttach()) return;
        hlsRecoveryAttempts = 0;
      });
      controller.on(window.Hls.Events.ERROR, (_event, data) => {
        if (!isActiveAttach()) return;
        if (!data?.fatal) return;
        if (
          accessScope === 'lan' && isLanRemux(currentTranscode)
          && !currentTranscode?.forceGpu && hlsFatalCodecUnsupported(data)
        ) {
          failHlsPlayback(
            new Error(`浏览器不支持原码流：${data.details}`),
            {announce: false},
          );
          void fallbackLanRemuxToGpu(data);
          return;
        }
        if (
          data.type === window.Hls.ErrorTypes.NETWORK_ERROR
          && hlsRecoveryAttempts < 4
        ) {
          hlsRecoveryAttempts += 1;
          setStatus(
            `播放流正在增长，等待下一批分片（重试 ${hlsRecoveryAttempts}/4）…`,
            'warn',
          );
          setTimeout(() => {
            if (!isActiveAttach()) return;
            if (manifestParsed) controller.startLoad(Math.max(0, player.currentTime));
            else loadPlaylist();
          }, 500 * hlsRecoveryAttempts);
          return;
        }
        if (
          data.type === window.Hls.ErrorTypes.MEDIA_ERROR
          && hlsRecoveryAttempts < 2
        ) {
          hlsRecoveryAttempts += 1;
          controller.recoverMediaError();
          return;
        }
        failHlsPlayback(
          `HLS 播放发生错误：${data.details || data.type || '未知错误'}`,
        );
      });
      attempt.timer = setTimeout(() => {
        if (!isActiveAttach()) return;
        failHlsPlayback(
          new Error(
            mediaAttached
              ? 'HLS 播放列表加载超时'
              : 'HLS MediaSource 挂载超时',
          ),
          {announce: false},
        );
      }, Math.max(HLS_MANIFEST_TIMEOUT_MS, HLS_PLAYBACK_READY_TIMEOUT_MS));
      // Hls.js owns the MediaSource object URL and calls media.load() while
      // attaching it. Calling player.load() again here resets that pending
      // MediaSource before sourceopen/MEDIA_ATTACHED on Chromium. Load the
      // manifest only after Hls.js confirms that the media element is bound.
      player.setAttribute('preload', 'auto');
      controller.attachMedia(player);
      try {
        const ready = await attempt.promise;
        if (!ready || !isActiveAttach()) {
          if (await joinFallbackForThisAttach()) return;
          return;
        }
      } catch (error) {
        if (await joinFallbackForThisAttach()) return;
        throw error;
      }
    } else if (player.canPlayType('application/vnd.apple.mpegurl')) {
      if (resumePosition > 0) {
        player.addEventListener('loadedmetadata', () => {
          try { player.currentTime = resumePosition; } catch {}
        }, {once: true});
      }
      player.setAttribute('preload', 'auto');
      player.src = playlist;
      player.load();
    } else {
      throw new Error('当前浏览器不支持 HLS/MSE 播放');
    }
    updatePlayerControls();
  }
  if (autoplay) {
    try {
      await player.play();
      setStatus(transcodeProgressMessage(transcode), 'good');
    } catch (error) {
      // A rejection from the old remux no longer describes the active GPU
      // generation once this session has entered fallback.
      if (await joinFallbackForThisAttach()) return;
      if (error?.name === 'NotAllowedError') {
        setStatus('转码流已就绪，请点击播放器中的播放按钮继续。', 'good');
      } else if (
        activeLanRemuxPlaybackIsUnsupported(error, player)
        && await fallbackLanRemuxToGpu(error, {nativeUnsupported: true})
      ) {
        return;
      } else {
        throw error;
      }
    }
  }
}

function showTranscodeSession(data, {announce = true, seekAttempt = null} = {}) {
  const transcode = transcodeFromServer(data);
  const generationChanged = Boolean(
    currentTranscode
    && currentTranscode.sessionId === transcode.sessionId
    && currentTranscode.generation !== transcode.generation
  );
  if (generationChanged && attachedPlaylist) {
    destroyMediaSource({preserveTimelineSeek: Boolean(seekAttempt)});
  }
  currentTranscode = transcode;
  if (transcode.resumable) persistTranscode(transcode);
  pendingPlayback = null;
  lastPlayback = null;
  forgetStoredPlayback();
  setSelection({
    name: transcode.filename,
    path: transcode.path,
    size: transcode.size,
    type: 'file',
  });
  renderTrackSelectors(transcode);
  availableDuration = generationChanged
    ? Math.max(transcode.timelineOffsetSeconds, transcode.generatedDurationSeconds)
    : Math.max(availableDuration, transcode.generatedDurationSeconds);
  updateTimeline();
  $('mediaSerial').textContent = transcode.status === 'caching-iso'
    ? 'ISO 顺序缓存中…'
    : transcode.status === 'switching'
      ? '正在切换播放流…'
    : ['probing', 'selecting'].includes(transcode.status)
      ? '正在准备轨道…'
      : isLanRemux(transcode)
        ? '原码流封装中…'
        : '飞牛 GPU 转码中…';
  $('refresh').disabled = true;
  $('refresh').textContent = transcode.status === 'failed' ? '播放流失败' : '播放中';
  $('breadcrumbs').replaceChildren(Object.assign(document.createElement('span'), {
    className: 'selection-label',
    textContent: '当前网页转码会话',
  }));
  showEmpty(
    $('fileList'),
    transcode.status === 'failed' ? '网页播放流失败' : '目录浏览已暂停',
    transcode.status === 'failed'
      ? '可在左侧查看错误并点击“结束播放并释放缓存”，然后重新选择影片。'
      : `${transcode.filename} 正在缓存或生成播放流；返回本页后会自动恢复进度和停止按钮。`,
  );
  const tone = transcode.status === 'failed'
    ? 'bad'
    : transcode.playlistReady ? 'good' : 'warn';
  if (announce && !actionBusy && !timelineSeekFailure) setStatus(transcodeProgressMessage(transcode), tone);
  updateActionButtons();
  startTranscodePolling();
}

function showForeignTranscode(data) {
  currentTranscode = null;
  $('trackControls').hidden = true;
  trackSignature = '';
  $('mediaSerial').textContent = '其它网页播放会话';
  $('refresh').disabled = true;
  $('refresh').textContent = '播放中';
  showEmpty(
    $('fileList'),
    '目录浏览已暂停',
    '另一客户端正在进行网页播放流处理；会话结束后本页自动恢复。',
  );
  setStatus(data.message || '另一客户端正在进行网页播放流处理。', 'warn');
  updateActionButtons();
  startTranscodePolling(true);
}

function startTranscodePolling(foreign = false) {
  if (transcodePollTimer) return;
  transcodePollTimer = setInterval(async () => {
    if (document.hidden || actionBusy || transcodePollInFlight) return;
    transcodePollInFlight = true;
    try {
      const data = await recoverTranscodeSession();
      if (actionBusy || pendingTimelineSeek) return;
      if (data.resumable) {
        const previousPlaylist = currentTranscode?.playlist;
        showTranscodeSession(data, {announce: true});
        if (
          transcodeWantsPlayback && currentTranscode.playlistReady
          && (!attachedPlaylist || previousPlaylist !== currentTranscode.playlist)
        ) {
          try {
            await attachTranscodePlayback(currentTranscode, {autoplay: true});
          } catch (error) {
            setStatus(`网页播放未能启动：${error.message}`, 'bad');
          }
        }
        return;
      }
      if (data.active) {
        if (!foreign) showForeignTranscode(data);
        return;
      }
      clearInterval(transcodePollTimer);
      transcodePollTimer = null;
      currentTranscode = null;
      transcodeWantsPlayback = false;
      forgetStoredTranscode();
      destroyMediaSource();
      await loadDirectory('');
      setStatus('网页播放会话已结束，临时空间已回收。', 'good');
    } catch {
    } finally {
      transcodePollInFlight = false;
    }
  }, 1500);
}

async function issueTranscode() {
  if (!playbackAllowed || !transcodeAllowed || !selected) {
    throw new Error('当前访问环境不能启动网页兼容播放');
  }
  if (currentTranscode?.resumable) return currentTranscode;
  const data = await postJson('/api/tape/transcode-start', {path: selected.path});
  currentTranscode = transcodeFromServer(data.transcode);
  persistTranscode(currentTranscode);
  showTranscodeSession(data.transcode, {announce: true});
  return currentTranscode;
}

async function configureTranscodeTracks(positionSeconds = 0, {seekAttempt = null} = {}) {
  if (!currentTranscode?.resumable || !currentTranscode.trackSelectionConfigurable) {
    throw new Error('音轨、字幕或播放位置当前不能切换');
  }
  const runtimeSwitch = currentTranscode.status !== 'selecting';
  const audioTrack = seekAttempt
    ? currentTranscode.selectedAudioTrack : Number.parseInt($('audioTrack').value, 10);
  const subtitleTrack = seekAttempt
    ? currentTranscode.selectedSubtitleTrack : Number.parseInt($('subtitleTrack').value, 10);
  if (!Number.isInteger(audioTrack) || !Number.isInteger(subtitleTrack)) {
    throw new Error('请选择有效的音轨与字幕');
  }
  const data = await postJson('/api/tape/transcode-configure', {
    session_id: currentTranscode.sessionId,
    token: currentTranscode.token,
    audio_track: audioTrack,
    subtitle_track: subtitleTrack,
    position_seconds: Math.max(0, Number(positionSeconds) || 0),
  }, {timeoutMs: seekAttempt ? 15000 : 0});
  if (seekAttempt) assertTimelineSeek(seekAttempt);
  if (runtimeSwitch) destroyMediaSource({preserveTimelineSeek: Boolean(seekAttempt)});
  showTranscodeSession(data.transcode, {announce: !seekAttempt, seekAttempt});
  return currentTranscode;
}

async function switchTracksDuringPlayback() {
  if (
    !currentTranscode?.trackSelectionConfigurable
    || currentTranscode.status === 'selecting'
    || actionBusy
  ) return;
  const position = absolutePlaybackPosition();
  actionBusy = true;
  updateActionButtons();
  setStatus(
    `正在从 ${formatMediaTime(position)} 切换音轨或字幕，源影片缓存保持不变…`,
    'warn',
  );
  try {
    await configureTranscodeTracks(position);
    transcodeWantsPlayback = true;
  } catch (error) {
    setStatus(`切换音轨或字幕失败：${error.message}`, 'bad');
  } finally {
    actionBusy = false;
    updateActionButtons();
  }
}

async function stopTranscode() {
  cancelTimelineSeek();
  if (!currentTranscode?.resumable) return;
  const session = currentTranscode;
  actionBusy = true;
  updateActionButtons();
  setStatus(`正在停止${deliveryProcessLabel(session)}并回收源影片与 HLS 缓存…`, 'warn');
  try {
    const result = await postJson('/api/tape/transcode-stop', {
      session_id: session.sessionId,
      token: session.token,
    });
    if (result.stopped) {
      currentTranscode = null;
      $('trackControls').hidden = true;
      trackSignature = '';
      transcodeWantsPlayback = false;
      forgetStoredTranscode();
      destroyMediaSource();
      if (transcodePollTimer) {
        clearInterval(transcodePollTimer);
        transcodePollTimer = null;
      }
      await loadDirectory('');
      setStatus('网页播放流已停止，临时空间已回收。', 'good');
    } else {
      setStatus('已发出停止请求，正在等待播放流处理与磁带读取退出。', 'warn');
    }
  } catch (error) {
    setStatus(`停止网页转码失败：${error.message}`, 'bad');
  } finally {
    actionBusy = false;
    updateActionButtons();
  }
}

async function loadDirectory(path = '') {
  if (!playbackAllowed || currentTranscode || lastPlayback || pendingPlayback) return;
  const button = $('refresh');
  button.disabled = true;
  button.textContent = '读取中…';
  try {
    const response = await fetch(
      `/api/tape/browse?path=${encodeURIComponent(path)}`,
      {cache: 'no-store'},
    );
    const data = await responseJson(response);
    currentPath = data.path || '';
    $('mediaSerial').textContent = data.media?.media_serial || '已挂载（序列号未记录）';
    renderBreadcrumbs(data.breadcrumbs || [{name: '磁带根目录', path: ''}]);
    if (!data.mounted) {
      destroyMediaSource();
      setSelection(null);
      $('selectionName').textContent = 'LTFS 尚未挂载';
      $('selectionMeta').textContent = data.message || '请先返回归档中心挂载磁带。';
      showEmpty($('fileList'), '当前磁带未挂载', '请先返回归档中心挂载磁带。');
      setStatus('当前没有可播放的磁带。', 'warn');
      return;
    }
    renderEntries(data);
    setStatus(
      accessScope === 'public-transcode'
        ? `已读取 ${data.count} 个目录项目；公网网页播放只使用 8 Mbps 以下 GPU 转码流。`
        : `已读取 ${data.count} 个目录项目；请选择媒体文件。`,
      'good',
    );
  } catch (error) {
    showEmpty($('fileList'), '目录暂时不可读取', String(error.message));
    setStatus(error.message, 'bad');
  } finally {
    button.disabled = !playbackAllowed || Boolean(currentTranscode || lastPlayback || pendingPlayback);
    button.textContent = currentTranscode || lastPlayback || pendingPlayback ? '播放中' : '刷新目录';
    updatePlaybackProgress();
  }
}

async function issuePlayback(player = 'web') {
  if (!directAllowed || !selected) throw new Error('原始播放只允许局域网访问');
  if (
    lastPlayback && lastPlayback.path === selected.path
    && lastPlayback.expiresAt > Date.now() + 10000
  ) return lastPlayback;
  if (issuePromise) return issuePromise;
  issuePromise = (async () => {
    const request = {path: selected.path};
    if (player === 'infuse') request.player = 'infuse';
    const data = await postJson('/api/tape/playback-token', request);
    lastPlayback = playbackFromServer(data.playback);
    persistPlayback(lastPlayback);
    setSelection(selected);
    startDirectPolling();
    return lastPlayback;
  })();
  try {
    return await issuePromise;
  } finally {
    issuePromise = null;
  }
}

function safeInfuseErrorText(value) {
  return String(value || '').replace(/(?:https?|infuse):\/\/\S+/gi, '[URL omitted]')
    .replace(/[A-Za-z0-9_-]{32,}/g, '[redacted]').replace(/\s+/g, ' ').slice(0, 300);
}

function infuseErrorMessage(detail) {
  return [detail?.error_domain, detail?.error_code && `代码 ${detail.error_code}`,
    detail?.error_message].filter(Boolean).map(safeInfuseErrorText).join(' · ')
    || 'Infuse 未返回具体错误码';
}

async function waitForInfuseStartup(playback, opening) {
  const deadline = Date.now() + 15 * 60 * 1000;
  while (!opening.cancelled) {
    const data = await postJson('/api/tape/infuse-ready', {release_token: playback.releaseToken});
    if (opening.cancelled || lastPlayback?.releaseToken !== playback.releaseToken) return false;
    playback.diskCache = data.disk_cache || playback.diskCache;
    lastPlayback = playback;
    persistPlayback(playback);
    updateActionButtons();
    if (data.ready === true) return true;
    const total = Math.max(0, Number(data.total_bytes) || 0);
    const cached = Math.min(total, Math.max(0, Number(data.cached_bytes) || 0));
    setStatus(`正在准备 Infuse 启动缓存：${formatBytes(cached)} / ${formatBytes(total)}；就绪后自动打开，可点击“结束播放并释放缓存”取消。`, 'warn');
    if (Date.now() >= deadline) throw new Error('启动缓存等待超时；已有缓存保留，可稍后重试');
    await new Promise(resolve => setTimeout(resolve, 1000));
  }
  return false;
}

function openInfuse(playback, opening = null) {
  const callback = new URL('/play', location.origin);
  callback.searchParams.set('release', playback.releaseToken);
  callback.searchParams.set('infuse_result', 'success');
  const encodedCallback = encodeURIComponent(callback.href);
  callback.searchParams.set('infuse_result', 'error');
  const target = `infuse://x-callback-url/play?url=${encodeURIComponent(playback.stream)}&filename=${encodeURIComponent(playback.filename)}&x-success=${encodedCallback}&x-error=${encodeURIComponent(callback.href)}`;
  persistPlayback(playback);
  setStatus('播放会话已保留，正在打开本机 Infuse；返回本页后仍可重新打开或手动结束。', 'good');
  setTimeout(() => {
    if (!opening?.cancelled && lastPlayback?.releaseToken === playback.releaseToken) location.href = target;
  }, 50);
}

async function finishPlayback() {
  cancelTimelineSeek();
  if (infuseOpening) infuseOpening.cancelled = true;
  if (currentTranscode?.resumable) {
    await stopTranscode();
    return;
  }
  if (!lastPlayback && pendingPlayback) {
    await cancelPlaybackPreparation();
    return;
  }
  const releaseToken = lastPlayback?.releaseToken;
  if (!releaseToken) return;
  actionBusy = true;
  updateActionButtons();
  destroyMediaSource();
  try {
    const result = await releasePlaybackCache(releaseToken);
    lastPlayback = null;
    forgetStoredPlayback();
    if (result.cache_released) {
      await loadDirectory('');
      setStatus('播放已结束，临时缓存已释放。', 'good');
    } else {
      setStatus('已发送缓存释放请求，剩余连接关闭后自动回收。', 'good');
    }
  } catch (error) {
    setStatus(`释放播放缓存失败：${error.message}`, 'bad');
  } finally {
    actionBusy = false;
    updateActionButtons();
  }
}

$('webPlay').addEventListener('click', async () => {
  timelineSeekFailure = '';
  actionBusy = true;
  transcodeWantsPlayback = true;
  updateActionButtons();
  try {
    if (currentTranscode?.status === 'selecting') {
      setStatus(`正在应用所选音轨与字幕并启动${deliveryProcessLabel()}…`, 'warn');
      setPlayerSettingsOpen(false);
      await configureTranscodeTracks();
      return;
    }
    if (currentTranscode?.playlistReady) {
      await attachTranscodePlayback(currentTranscode, {
        autoplay: true,
        forceReload: true,
      });
      return;
    }
    if (shouldAttemptDirectWebPlayback(selected)) {
      setStatus('正在建立影片临时缓存并准备原始播放链接…');
      const playback = await issuePlayback();
      const player = $('player');
      player.src = playback.stream;
      attachedPlaylist = playback.stream;
      directWebPlaybackToken = directStreamToken(playback);
      player.load();
      try {
        await player.play();
      } catch (error) {
        if (!directPlaybackIsUnsupported(error, player)) throw error;
        await fallbackDirectPlaybackToTranscode(error);
        return;
      }
      setStatus('正在原始播放；磁带会在后台连续读取影片到飞牛临时缓存。', 'good');
    } else {
      setStatus(
        accessScope === 'public-transcode'
          ? '正在启动飞牛 GPU 公网低码率转码；不会向公网提供原文件…'
          : '正在顺序缓存并分析音轨与字幕；识别完成后请确认所选轨道…',
        'warn',
      );
      const transcode = await issueTranscode();
      if (transcode.playlistReady) {
        await attachTranscodePlayback(transcode, {autoplay: true});
      }
    }
  } catch (error) {
    setStatus(`网页播放未能启动：${error.message}`, 'bad');
  } finally {
    actionBusy = false;
    updateActionButtons();
  }
});

$('infusePlay').addEventListener('click', async () => {
  if (!directAllowed || infuseOpening) return;
  const opening = {cancelled: false};
  infuseOpening = opening;
  const reusing = lastPlayback && lastPlayback.path === selected?.path
    && lastPlayback.expiresAt > Date.now() + 10000;
  const isIso = ['iso', 'img'].includes(extension(selected?.name || ''));
  const started = Date.now();
  const waiting = reusing
    ? '正在恢复已有播放会话'
    : isIso
      ? '正在准备 UDF/BDMV、主影片关键区间并建立飞牛临时缓存'
      : '磁带正在定位并建立飞牛临时缓存';
  actionBusy = true;
  updateActionButtons();
  setStatus(`${waiting}，就绪后自动打开 Infuse…`);
  const timer = setInterval(() => {
    setStatus(`${waiting}，已等待 ${Math.floor((Date.now() - started) / 1000)} 秒；请勿重复点击…`);
  }, 1000);
  try {
    const playback = await issuePlayback('infuse');
    clearInterval(timer);
    if (await waitForInfuseStartup(playback, opening)) openInfuse(playback, opening);
  } catch (error) {
    if (!opening.cancelled) setStatus(`磁带准备或 Infuse 播放未能启动：${error.message}`, 'bad');
  } finally {
    clearInterval(timer);
    if (infuseOpening === opening) infuseOpening = null;
    actionBusy = false;
    updateActionButtons();
  }
});

$('copyLink').addEventListener('click', async () => {
  if (!directAllowed) return;
  try {
    const playback = lastPlayback || await issuePlayback();
    const method = await copyPlaybackText(playback.stream);
    setStatus(
      method === 'manual'
        ? '浏览器不允许自动写入剪贴板，已显示播放链接供手动复制。'
        : '局域网原始播放链接已复制；链接绑定当前设备 IP 和当前磁带。',
      method === 'manual' ? 'warn' : 'good',
    );
  } catch (error) {
    setStatus(`复制失败：${error.message}`, 'bad');
  }
});

$('releasePlayback').addEventListener('click', () => finishPlayback());
$('refresh').addEventListener('click', () => loadDirectory(currentPath));
$('audioTrack').addEventListener('change', () => {
  if (currentTranscode?.status === 'selecting') {
    showPlayerControls();
    return;
  }
  setPlayerSettingsOpen(false);
  switchTracksDuringPlayback();
});
$('subtitleTrack').addEventListener('change', () => {
  if (currentTranscode?.status === 'selecting') {
    showPlayerControls();
    return;
  }
  setPlayerSettingsOpen(false);
  switchTracksDuringPlayback();
});
$('timelineSeek').addEventListener('input', event => {
  timelineDragging = true;
  event.target.classList.add('dragging');
  showPlayerControls();
  const preview = Number(event.target.value) || 0;
  showTimelineTooltip(preview);
  updateTimeline({preview});
});
$('timelineSeek').addEventListener('change', event => {
  const maximum = Math.max(
    0,
    Number(currentTranscode?.durationSeconds)
      || Number(event.target.max)
      || availableDuration,
  );
  const target = Math.min(
    Math.max(0, Number(event.target.value) || 0),
    maximum,
  );
  timelineDragging = false;
  event.target.classList.remove('dragging');
  hideTimelineTooltip();
  showPlayerControls();
  void seekTimelineTo(target);
});
$('player').addEventListener('timeupdate', () => {
  setPlayerBuffering(false);
  if (!timelineDragging) updateTimeline();
});
$('player').addEventListener('progress', () => updateTimeline());
$('player').addEventListener('durationchange', () => updateTimeline());
$('player').addEventListener('loadedmetadata', () => updateTimeline());
$('player').addEventListener('play', () => {
  setPlayerBuffering(false);
  updatePlayerControls();
  showPlayerControls();
});
$('player').addEventListener('playing', () => setPlayerBuffering(false));
$('player').addEventListener('canplay', () => setPlayerBuffering(false));
$('player').addEventListener('seeked', () => setPlayerBuffering(false));
$('player').addEventListener('emptied', () => setPlayerBuffering(false));
$('player').addEventListener('abort', () => setPlayerBuffering(false));
$('player').addEventListener('waiting', () => setPlayerBuffering(true));
$('player').addEventListener('stalled', () => setPlayerBuffering(true));
$('player').addEventListener('seeking', () => setPlayerBuffering(true));
$('player').addEventListener('pause', () => {
  setPlayerBuffering(false);
  updatePlayerControls();
  showPlayerControls();
});
$('player').addEventListener('volumechange', () => updatePlayerControls());
$('timelineSeek').addEventListener('pointermove', event => {
  if (event.target.disabled) return;
  const bounds = event.target.getBoundingClientRect();
  const ratio = bounds.width > 0
    ? (event.clientX - bounds.left) / bounds.width
    : 0;
  showTimelineTooltip((Number(event.target.max) || 0) * ratio, ratio);
});
$('timelineSeek').addEventListener('pointerleave', () => {
  if (!timelineDragging) hideTimelineTooltip();
});
$('timelineSeek').addEventListener('pointerdown', () => {
  timelineDragging = true;
  $('timelineSeek').classList.add('dragging');
  showPlayerControls();
});
$('timelineSeek').addEventListener('pointerup', () => {
  timelineDragging = false;
  $('timelineSeek').classList.remove('dragging');
  hideTimelineTooltip();
  showPlayerControls();
});
$('timelineSeek').addEventListener('pointercancel', () => {
  timelineDragging = false;
  $('timelineSeek').classList.remove('dragging');
  hideTimelineTooltip();
  showPlayerControls();
});
$('player').addEventListener('error', event => {
  setPlayerBuffering(false);
  const player = $('player');
  if (lanRemuxGpuFallbackPromise) {
    // The old generation can emit another native error while the backend is
    // already switching. Do not let it overwrite the new GPU state.
    event.stopImmediatePropagation();
    return;
  }
  if (activeLanRemuxPlaybackIsUnsupported(player.error, player)) {
    // ArtPlayer retries option.url after native media errors.  The application
    // owns the HLS source, so stop that retry from replacing the GPU fallback.
    event.stopImmediatePropagation();
    void fallbackLanRemuxToGpu(player.error, {nativeUnsupported: true});
    return;
  }
  if (hlsController) return;
  if (isDirectWebPlaybackActive() && directPlaybackIsUnsupported(null, player)) {
    fallbackDirectPlaybackToTranscode(player.error).catch(error => {
      setStatus(`自动切换兼容播放失败：${error.message || '未知错误'}`, 'bad');
    });
    return;
  }
  setStatus(
    currentTranscode
      ? '浏览器未能读取转码流；请等待分片生成后重试。'
      : '浏览器无法解码原文件，可尝试飞牛网页兼容播放或 Infuse。',
    'bad',
  );
}, {capture: true});
$('player').addEventListener('ended', () => {
  setPlayerBuffering(false);
  if (pendingTimelineSeek) return;
  if (!currentTranscode) {
    finishPlayback();
    return;
  }
  const fullDuration = Number(currentTranscode.durationSeconds) || 0;
  if (
    currentTranscode.status === 'complete'
    && fullDuration > 0
    && absolutePlaybackPosition() >= fullDuration - 1
  ) {
    setStatus('影片已播放完；可拖动时间轴重播，或手动结束并释放缓存。', 'good');
    return;
  }
  setStatus('播放已追上正在生成的分片，正在等待飞牛继续处理播放流…', 'warn');
  if (streamWaitingTimer) return;
  streamWaitingTimer = setTimeout(async () => {
    streamWaitingTimer = null;
    try {
      const data = await recoverTranscodeSession();
      if (!data.resumable) return;
      showTranscodeSession(data, {announce: false});
      if (currentTranscode.playlistReady) {
        if (hlsController) {
          hlsController.startLoad(Math.max(0, $('player').currentTime));
          await $('player').play();
        } else {
          await attachTranscodePlayback(currentTranscode, {
            autoplay: true,
            forceReload: true,
          });
        }
      }
    } catch (error) {
      setStatus(`等待后续分片失败：${error.message}`, 'bad');
    }
  }, 1500);
});

async function initialize() {
  const callbackToken = infuseCallbackState.releaseToken;
  const callbackError = infuseCallbackState.error;
  infuseCallbackState.releaseToken = '';
  try {
    const response = await fetch('/api/tape/playback-access', {cache: 'no-store'});
    const access = await responseJson(response);
    playbackAllowed = access.allowed === true;
    directAllowed = access.direct_allowed === true;
    transcodeAllowed = access.transcode_allowed === true;
    accessScope = String(access.scope || 'denied');
    if (accessScope === 'lan') {
      $('lanState').textContent = '局域网 · 原始直放与无损封装优先';
      $('lanState').className = 'lan-state allowed';
      $('publicNotice').hidden = true;
    } else if (accessScope === 'public-transcode') {
      $('lanState').textContent = '公网 · 仅 GPU 低码率播放';
      $('lanState').className = 'lan-state denied';
      $('publicNotice').hidden = false;
    } else {
      $('lanState').textContent = '播放访问已禁用';
      $('lanState').className = 'lan-state denied';
      $('publicNotice').hidden = false;
    }
    if (!playbackAllowed) {
      $('playbackWorkspace').setAttribute('aria-disabled', 'true');
      $('mediaSerial').textContent = '访问来源不受信任';
      showEmpty(
        $('fileList'),
        '当前访问不能播放',
        '请使用飞牛局域网地址，或从受信任的公网入口重新打开。',
      );
      setStatus(access.message || '当前访问来源不能使用磁带播放。', 'warn');
      updateActionButtons();
      return;
    }

    const transcode = await recoverTranscodeSession();
    if (transcode.resumable) {
      transcodeWantsPlayback = transcode.playlist_ready === true;
      showTranscodeSession(transcode, {announce: true});
      if (currentTranscode.playlistReady) {
        try {
          await attachTranscodePlayback(currentTranscode, {autoplay: true});
        } catch (error) {
          setStatus(`转码会话已恢复，请点击“重新打开网页播放”：${error.message}`, 'warn');
        }
      }
      return;
    }
    if (transcode.active) {
      showForeignTranscode(transcode);
      return;
    }

    let callbackMessage = '';
    if (directAllowed && callbackToken) {
      try {
        if (callbackError) {
          const result = await postJson('/api/tape/infuse-error', {
            release_token: callbackToken, ...infuseCallbackState.details,
          });
          callbackMessage = `Infuse 播放出错：${infuseErrorMessage(result.error)}。${result.cache_preserved
            ? '缓存已保留，可重试或手动结束。' : '缓存已结束，请重新选择影片。'}`;
        } else {
          const result = await releasePlaybackCache(callbackToken);
          forgetStoredPlayback();
          callbackMessage = result.cache_released
            ? 'Infuse 已关闭，临时缓存已自动释放。'
            : 'Infuse 已关闭，缓存将在剩余连接结束后自动释放。';
        }
      } catch (error) {
        callbackMessage = callbackError
          ? `Infuse 播放出错：${infuseErrorMessage(infuseCallbackState.details)}；错误记录失败：${error.message}。未请求释放缓存。`
          : `Infuse 已返回，但缓存释放失败：${error.message}`;
      }
    }
    if (directAllowed) {
      const active = await recoverPlaybackSession();
      if (active.active && active.resumable) {
        showRecoveredPlayback(active);
        if (callbackMessage) {
          setStatus(callbackMessage, callbackError || callbackMessage.includes('失败') ? 'bad' : 'good');
        }
        return;
      }
      if (active.active && active.preparing) {
        showPreparingPlayback(active);
        return;
      }
      if (active.active) {
        showUnrecoverablePlayback(active);
        return;
      }
    }
    $('refresh').disabled = false;
    await loadDirectory('');
    if (callbackMessage) {
      setStatus(callbackMessage, callbackError || callbackMessage.includes('失败') ? 'bad' : 'good');
    }
  } catch (error) {
    $('lanState').textContent = '访问范围检查失败';
    $('lanState').className = 'lan-state denied';
    $('publicNotice').hidden = false;
    showEmpty($('fileList'), '无法确认访问环境', '播放功能保持关闭。');
    setStatus(`无法确认播放权限：${error.message}`, 'bad');
  }
}

initialize();
