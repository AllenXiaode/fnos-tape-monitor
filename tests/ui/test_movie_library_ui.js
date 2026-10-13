const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const web = path.resolve(__dirname, '../../app/web');
const html = fs.readFileSync(path.join(web, 'index.html'), 'utf8');
const source = fs.readFileSync(path.join(web, 'movies.js'), 'utf8');

function element(value = '') {
  return {value, hidden: false, innerHTML: '', dataset: {}, handlers: {}, attributes: {},
    classList: {toggle() {}}, addEventListener(type, callback) {this.handlers[type] = callback;},
    setAttribute(key, value) {this.attributes[key] = value;}, removeAttribute(key) {delete this.attributes[key];},
    querySelectorAll() {return [];}, querySelector() {return null;}, scrollIntoView() {}};
}

(async () => {
  const nodes = new Map([...html.matchAll(/\bid="([^"]+)"/g)].map(match => [match[1], element()]));
  const find = id => {assert(nodes.has(id), `Missing DOM element ${id}`); return nodes.get(id);};
  const pages = [...html.matchAll(/data-page="([^"]+)"/g)].map(match => ({...element(), dataset: {page: match[1]}}));
  const links = [...html.matchAll(/data-page-link="([^"]+)"/g)].map(match => ({...element(), dataset: {pageLink: match[1]}}));
  const pagers = [element(), element()];
  const viewLinks = ['posters', 'files'].map(view => ({...element(), dataset: {movieView: view}}));
  find('movieViews').querySelectorAll = () => viewLinks;
  find('page-movies').querySelectorAll = () => pagers;
  find('page-movies').querySelector = () => pagers[0];
  find('movieSort').value = 'douban';
  const movies = Array.from({length: 26}, (_, index) => ({
    id: `movie-${index}`, title: `Movie ${index}`, year: 2024, genres: ['Drama'],
    douban_rating: 9 - index / 10, imdb_rating: 7, version_count: 1, tape_count: 1,
    locations: [{media_serial: 'MEDIA001', tape_path: `Archive/Movie ${index}/video.mkv`, name: 'video.mkv', size: 1024}]
  }));
  movies[0].title = '<Movie & 0>';
  let requests = 0;
  const context = vm.createContext({console, URLSearchParams,
    document: {getElementById: find, title: '', querySelectorAll: selector => selector === '.app-page' ? pages : links},
    location: {hash: '#movies'},
    fetch: async () => {requests++; return {ok: true, json: async () => ({movies, tapes: []})};},
    window: {scrollTo() {}}, requestAnimationFrame: fn => fn(), scrollTo() {},
    queueMicrotask: fn => fn(), loadTaskLogs() {}, loadMaintenance() {}, loadInstallationSettings() {}, fitCoverDirectoryLists() {}
  });
  context.history = {replaceState(_a, _b, hash) {context.location.hash = hash;}};
  vm.runInContext(source, context);
  await context.window.MovieWall.onRoute();
  assert.equal((find('movieGrid').innerHTML.match(/class="movie-card"/g) || []).length, 24);
  assert(find('movieGrid').innerHTML.includes('&lt;Movie &amp; 0&gt;'));
  assert(!find('movieGrid').innerHTML.includes('<Movie & 0>'));
  assert(pagers.every(pager => pager.innerHTML.includes('第 1 / 2 页')));
  pagers[0].handlers.click({target: {closest: () => ({dataset: {moviePage: '2'}})}});
  assert.equal((find('movieGrid').innerHTML.match(/class="movie-card"/g) || []).length, 2);
  find('movieQuery').value = 'Movie 25';
  find('movieQuery').handlers.input();
  assert.equal((find('movieGrid').innerHTML.match(/class="movie-card"/g) || []).length, 1);
  context.location.hash = '#movies?id=movie-0';
  await context.window.MovieWall.onRoute();
  assert.equal(find('movieDetail').hidden, false);
  assert(find('movieDetail').innerHTML.includes('MEDIA001'));
  assert(find('movieDetail').innerHTML.includes('IMDb'));
  assert(find('movieDetail').innerHTML.includes('&lt;Movie &amp; 0&gt;'));
  context.location.hash = '#movies?view=files';
  await context.window.MovieWall.onRoute();
  assert.equal(find('movieFileSearch').hidden, false);
  assert.equal(find('movieWall').hidden, true);
  assert.equal(find('movieDetail').hidden, true);
  assert.equal(requests, 1);

  const routeSource = html.match(/const PAGE_TITLES=.*\nfunction applyPageRoute\(\).*\n/)[0];
  vm.runInContext("let siteName='Custom Archive';\n" + routeSource, context);
  for (const [hash, page, expectedHash] of [
    ['#movies?id=movie-0', 'movies', '#movies?id=movie-0'],
    ['#search', 'movies', '#movies?view=files'],
    ['#settings', 'settings', '#settings'],
    ['#install', 'settings', '#settings'],
  ]) {
    context.location.hash = hash;
    context.applyPageRoute();
    assert.equal(context.location.hash, expectedHash);
    assert.equal(pages.find(item => !item.hidden).dataset.page, page);
  }
  assert.equal(context.document.title, '设置 · Custom Archive');
  console.log('movie library UI: pagination, filtering, escaping, details, file search and settings routes passed');
})().catch(error => {console.error(error); process.exitCode = 1;});
