/* Movie wall and movie detail. All assets and locations come from the NAS. */
(() => {
  'use strict';
  const root = document.getElementById('page-movies');
  if (!root) return;
  const find = id => document.getElementById(id);
  const escape = value => String(value ?? '').replace(/[&<>"']/g, char => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]));
  const join = values => Array.isArray(values) && values.length ? values.join(' / ') : '未记录';
  const size = value => { if (!Number.isFinite(value)) return '—'; const units = ['B','KiB','MiB','GiB','TiB']; let i=0; while(value>=1024 && i<4){value/=1024;i++;} return `${value.toFixed(i ? 1 : 0)} ${units[i]}`; };
  const score = value => typeof value === 'number' && value > 0 ? value.toFixed(1) : '—';
  const votes = value => Number.isInteger(value) ? `${value.toLocaleString('zh-CN')} 人评分` : '暂无评分';
  const normalize = value => String(value ?? '').normalize('NFKC').toLocaleLowerCase('zh-CN');
  const pageSize = 24;
  let library = null, loading = null, currentPage = 1, wallScroll = 0, routeSequence = 0;
  const wall = find('movieWall');
  const detail = find('movieDetail');
  const fileSearch = find('movieFileSearch');
  const views = find('movieViews');
  // Official site favicons, bundled as data URLs for offline NAS browsing.
  const sourceIcons = {"douban":{"name":"豆瓣","src":"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAACAAAAAgCAYAAABzenr0AAABY0lEQVR4nGNkKBf0ZGBgmMvAwCDJQF/wnIGBIZmRoVzw2QBYDncE0wBaDgKSIAcMKGBBF3hQfpFBXlCWJpY9fP+YQaFTH0WMiWGAAdNAO4CRoVzw/4gOARZcEhfyDzHoS+pQxZKLz68wGEy0G2IhgAxuvr7DsOLiWgZSQIR+MIO6qAp1HHDj9S2Ghj2dJDnAQEqXKAcwMQwwYBrxDmAhJgQ0RNUYGlzKSQoskB6qOUBdVIWhnkQHDJ+6YEfSGgZ3NScw+/HHpwx2M7zxGngoYyuDLL80mL3z1j4Gj3khlEXBmssb4Q4AGczOwgYumHBFFcxymF6Ko2DHrb0ofE91V5xq0eXQ9ZLlgCcfnzFcfnENyRIXPA5AyIH0gPRS7AAQ2H5zDwMM2CtaMXCxcjKgA5AYSA6bHpIS4f+Odwy0BIwVQoMrGzINtAMYR3ybkGkwOOD5ANr/AuSAFBBjACx/CuqeAwAEDlq/Wx5v+gAAAABJRU5ErkJggg=="},"imdb":{"name":"IMDb","src":"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAACAAAAAgCAYAAABzenr0AAAB9UlEQVR4nGP8elTiP8MAAqaBtHzUAaMhMBoCoyEwKEKABV1g7d7vDIu3fmcQ5GNiyAnnZmie/RksLiPOzNCSxcuQUP8Brra/hI+hsOcTnM/IyMBgosXGUJnIzVA55TPDzQd/GNws2RmyQrmJd8D9Z38Zdp/8xSAhzMQQ7sYJZoMAJzsDQ7I/F5wPAl++/YfzBXkZGd5//s+w68QvBl0VFoZTV38znLrym0FWnJk6UfD9JwPD0YsIy9HBsjYBBhaoXS/f/oOLg2q6bUd+gPH////JcwAbK4Tec/InOCSwAWYmRgY2VkZMh+34zhBa/gGM+5d+Jc8BilIQrx0+/4tBUQoj1rACmGdDXTgZ/B0grgZFC1kO4OJkZJAUYWL48YuBQVEGf5wiJ0hY6AnzQ6zBEgMMRDkAZJaKLAtKaGAD2OKYEGAiVqGKLMRiJWnsDjh84Rc4ocJ8D3PL798MDJ+//kcJFTIdwAKmFaWxp4Hm2V8gBjIxMJhos8ItW7HrO8PqPT/AbB1lTL2M6G3CK3d/M5y78ZuBi52RwVKPjWHv6Z8MIgJMDJoKLGBf+thyMGw5DDHQ15adYfPhnyhRZajByqCjzMqw/dgPhtfv/zHoKLEyXLrzGxwiMV6cDKwsjPgdMOLqAqZRBzCMRsEAA6ZRBzCM9CgAAP2GmDQWkrr1AAAAAElFTkSuQmCC"},"tmdb":{"name":"TMDB","src":"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAADAAAAAwCAYAAABXAvmHAAAD9ElEQVR4nN1aTWxUVRT+znkzZdragaa2oZRB0tImAi1QVlQ0JspGQ4kbdctCWWNcKQkhRpe69WfBUmVDgkrYmGhCXAgJMC2JgjYhMq1hWrFW+jPz3jvm3Pdm+mbaTqcvbTLX7+XO/X3nfufec+ee+94jRHD2vQv94xOTp6dm/hl9srDU6/nSjAaAw7TQ2rxtorsjfeVg766Ln3x0/n6pjvRHZI7ePHP+lVv3/vgwl58dXCwUWUTQSCAipJqSfk/n9rEjA5n3v/rswlWiNjEKvPH2O6/+NDbxxeT0bLfSNoUNCAm57Xp6+9TIYO9bX3/+8Xf07rkP+q9cH7v0ey5/GBahr6fz9ujxwdf5zm+507n830ONZTC1oVyVs3LnqZnZk2rzjWo2q0G5Kmflzvpv02gLth4oZ+XOni8tsBSeLy0My8GwHAzLwbAcDMvBsBwMy8GwHAzLkai3oe8LiAAn4ZhY1nO6Q+9kI06KaGPPDRLMm6OAynIcQmZgJ/qOPIP2ng5QIgkXDE8InjA8ENwwNnktB8MN42i75ThShzAuuihO/Yni3Sy8BxOA5+lJJr4CSj7VnMTx0UMYfvkgmtItcMUxZIvCRoliJG/KynVOZb4UUFWGSJ0weIjAIy+icP0HuN9fBRYXaipRUwEd+RdODeH5U4fhUQJFT+DrJYAvBF8EIkFelVULMLEJFElX10VGSEoFKksDA61t4BMnwSD41y6r/a7JkWvZ/J6BLhw78SyY2QhfdZawBZBwDTz3ErB3XzwFdNYOHM2gNZ2qJL9pjFcKomhC+3wqDRwYrmlCayqQSDrYmWnfwhN+fYKlO6NkYsyAXnrQlNr9bqZ+siIRmkKNTtZUwHU9/PVobl2GW34YnckrmXiL+Nc7ORQW3Uol4jCmGGtAUVgC/ZKNt4iZCPezk7j78wPzVKy8juLYzKpKryOIGcjeBO6NK5kY+wABS4tFXPvyBrgpib7hvWCHQb5ZHab7UsrkVEnzoK+y1sTG9wjSJpTzXJXXtgy4Ahm/Cf/bS0oi/kamHT/Oz+Hypz9i/7GH6D/ai7auHRBHXYnAfajeYYNAK3bYkmsRTXvl+0IXw/XhTk+jkL0N79YN4Mm/67oStGfkNXn46HEwSmsg2CgFyVQSqdZtoNDRCiyDyhZSzlc4ckH9shVVtZdlx1B8HzI/DymNek1Ogt1d7fV5o0YOEdyCi7mlYj23ROhuEER1e6IbcqeX5TfWQ0iG5WBYDoblYFgOhuVgWA6G5WBYDnaY5mEpHKZ51jfgjba71gPlrNy5uyP9jb4Bt+k1nwDmrb1y50P7dl/s6dyRtWkOCIByVu72f2qA/8PHHghh4+c2/wFi+RSDcQjgFgAAAABJRU5ErkJggg=="},"people":{"name":"人民网","src":"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAABAAAAAQCAYAAAAf8/9hAAACzElEQVR4nG2TS2hUVxjHf9+55965kxnnkZgxGVIj6iKKGBciChrxgYguClLoqhQhVloXBamFLkQKlbrygQjixqXgE0FFAz4WQQRd+GwtSEh9kFTHaMbJeHPnzj1yLxOdWD845yzO9/++////nSN8FieRJe0ktmfQG5JYXQoeBpg9iyhf4AshTcCWNPpQEbe/HRtJG8QxuzvH3v4xvn/5eqAIPAduZnfe8qZwqgF2M9hXukn2F1yNKtaRrvqNCNzIiwA/A1dBRsoHVvw0rYCDOjCLxMq81khrCDNDpFA/NZWU3XlrUCy9SrQeFK1zaH2kfLjvz1jCSWRhB+6Dr0ioRA5PZoZuXCRlfuy4PnG0WW/5yJrZIvIP8BaRDmCFclBb01gqoRTicD/mFAI1Vn9uWGbH9adY+jTadtH25fevajtUEmuDE6EUQ0ApBgcCnnwzuizd8z/XbeeqaDsn2r47dOrJFqWRrsYoKoQME4DxJFraeHJiZNGMzLQK2n6CdghG/XD04X8tsYkm2gKKxuccXtQ98j1msQRPbo/MyWxsYkD5Tol/993+QUSQAZx77SQWt6KxXRbgmuPimuXopq4B4MtL48vjdzUWD01WckksvBlWSdUwA5OEeJF4T7bhyXemKiWqMQOisyGpgCd945N+LsDErJPt6b1yFqunDedRFq3SWH4S1SuOUSjOo5gfm9ow1g8Nf1Mhaphvy1xa/frNZrWF+uMq9WNV6kxQdyaoX/R9SqEnvaYqvxlPhgMf3ochz/AwtmL2ugWVCPzxL5xBxU85hdXnoqKX+Vwj3/cwfi26/4tsYdbejbus7vwvbmcWRLa7a/cdm/aZzmK1pEQfso30J1FoFMaSwdq8/Fjn173zW7rbFlZevCHfUzydnlv4NrHq90jYpwJTMbB03q/vnr7eVR2rtE4GQTxmy7JI5VLldLH14KYHw3ua8z8AeQT6CvvnCxwAAAAASUVORK5CYII="}};

  function poster(movie, large = false) {
    const placeholder = `<span class="movie-poster-placeholder" aria-hidden="true"><span>🎞</span><span>${escape(movie.title)}</span><small>海报待补全</small></span>`;
    return `<div class="movie-poster ${large ? 'movie-poster-large' : ''}">${placeholder}${movie.poster_url ? `<img src="${escape(movie.poster_url)}" alt="${escape(movie.title)} 海报" loading="${large ? 'eager' : 'lazy'}" decoding="async">` : ''}</div>`;
  }
  function quality(movie) {
    const names = movie.locations.map(file => file.name).join(' ');
    return /2160p|4k/i.test(names) ? '4K' : /1080p/i.test(names) ? '1080p' : /\.iso\b/i.test(names) ? 'ISO' : '';
  }
  function rating(movie, provider, expanded = false) {
    const value = movie[`${provider}_rating`];
    const name = provider === 'douban' ? '豆瓣' : 'IMDb';
    const voteText = Number.isInteger(movie[`${provider}_votes`]) ? votes(movie[`${provider}_votes`]) : value ? '评分人数未记录' : '暂无评分';
    const inner = `<span class="movie-rating-name ${provider}">${name}</span><strong>${score(value)}</strong>${expanded ? `<small>${escape(voteText)}</small>` : ''}`;
    if (expanded) return `<div class="movie-rating-box">${inner}</div>`;
    return `<span class="movie-rating-inline">${inner}</span>`;
  }
  function sourceLinks(movie) {
    const seen=new Set();
    const links=[['douban_url','影片资料'],['imdb_url','影片资料'],['source_url','简介来源']].flatMap(([field,kind])=>{
      if(!movie[field])return [];
      let url;
      try{url=new URL(movie[field]);}catch{return [];}
      if(!['http:','https:'].includes(url.protocol))return [];
      const key=url.origin+url.pathname.replace(/\/+$/,'')+url.search;
      if(seen.has(key))return [];
      seen.add(key);
      const host=url.hostname.toLowerCase();
      const site=/(^|\.)douban\.com$/.test(host)?'douban':/(^|\.)imdb\.com$/.test(host)?'imdb':/(^|\.)themoviedb\.org$/.test(host)?'tmdb':/(^|\.)people\.com\.cn$/.test(host)?'people':null;
      const name=site?sourceIcons[site].name:host;
      const icon=site?`<img src="${sourceIcons[site].src}" alt="" width="28" height="28">`:'<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="9"/><ellipse cx="12" cy="12" rx="4" ry="9"/><path d="M3 12h18M5 6h14M5 18h14"/></svg>';
      return [`<a class="movie-source-icon" href="${escape(url.href)}" target="_blank" rel="noopener noreferrer" aria-label="${escape(name+' '+kind+'（在新标签页打开）')}" title="${escape(name+' · '+kind)}">${icon}</a>`];
    });
    return links.length?`<nav class="movie-source-links" aria-label="影片资料来源">${links.join('')}</nav>`:'';
  }
  function filtered() {
    const terms = normalize(find('movieQuery').value).trim().split(/\s+/).filter(Boolean);
    const serial = find('movieTapeFilter').value;
    const genre = find('movieGenreFilter').value;
    const results = library.movies.filter(movie => {
      const haystack = normalize([movie.title, movie.original_title, movie.year, ...(movie.genres || []), ...movie.locations.flatMap(f => [f.media_serial, f.tape_serial, f.tape_path])].join(' '));
      return terms.every(term => haystack.includes(term)) && (!serial || movie.locations.some(file => file.media_serial === serial)) && (!genre || (movie.genres || []).includes(genre));
    });
    const mode = find('movieSort').value;
    results.sort((a,b) => mode === 'douban' || mode === 'imdb' ? (b[`${mode}_rating`] || 0) - (a[`${mode}_rating`] || 0) || a.title.localeCompare(b.title,'zh-CN') : mode === 'year' ? (b.year || 0) - (a.year || 0) || a.title.localeCompare(b.title,'zh-CN') : a.title.localeCompare(b.title,'zh-CN'));
    return results;
  }
  function renderPagination(total, pageCount) {
    const pages=[...new Set([1,currentPage-1,currentPage,currentPage+1,pageCount])].filter(page=>page>=1&&page<=pageCount).sort((a,b)=>a-b);
    let previous=0;
    const numbers=pages.map(page=>{
      const gap=previous&&page-previous>1?'<span class="movie-page-gap" aria-hidden="true">…</span>':'';
      previous=page;
      return `${gap}<button type="button" data-movie-page="${page}" aria-label="第 ${page} 页"${page===currentPage?' aria-current="page"':''}>${page}</button>`;
    }).join('');
    root.querySelectorAll('.movie-pagination').forEach((pager,index)=>{
      pager.hidden=!total;
      pager.innerHTML=total?`<span class="movie-page-summary">第 ${currentPage} / ${pageCount} 页 · 每页 ${pageSize} 部 · 显示 ${(currentPage-1)*pageSize+1}–${Math.min(currentPage*pageSize,total)} 部</span><div class="movie-page-controls"><button type="button" data-movie-page="${currentPage-1}"${currentPage===1?' disabled':''}>上一页</button>${numbers}<button type="button" data-movie-page="${currentPage+1}"${currentPage===pageCount?' disabled':''}>下一页</button><label class="movie-page-jump">跳至<select aria-label="跳转页码（${index?'下方':'上方'}）">${Array.from({length:pageCount},(_,i)=>`<option value="${i+1}"${i+1===currentPage?' selected':''}>第 ${i+1} 页</option>`).join('')}</select></label></div>`:'';
    });
  }
  function renderWall(reset = false) {
    if (!library) return;
    if (reset) {currentPage = 1; wallScroll = 0;}
    const results = filtered();
    const pageCount=Math.max(1,Math.ceil(results.length/pageSize));
    currentPage=Math.max(1,Math.min(currentPage,pageCount));
    const start=(currentPage-1)*pageSize;
    find('movieLibraryMeta').hidden = true;
    find('movieGrid').innerHTML = results.length ? results.slice(start,start+pageSize).map(movie => `<button type="button" class="movie-card" data-movie-id="${escape(movie.id)}" aria-label="查看 ${escape(movie.title)} 的影片资料和所属磁带">${poster(movie)}<span class="movie-card-tags">${quality(movie) ? `<span>${quality(movie)}</span>` : ''}<span>${movie.tape_count} 盘 · ${movie.version_count} 版本</span></span><span class="movie-card-title">${escape(movie.title)}</span><span class="movie-card-subtitle">${escape(movie.year || '年份待确认')}${movie.genres?.length ? ` / ${escape(movie.genres.slice(0,2).join(' / '))}` : ''}</span><span class="movie-card-ratings">${rating(movie,'douban')}${rating(movie,'imdb')}</span></button>`).join('') : '<div class="movie-empty">没有符合筛选条件的电影</div>';
    renderPagination(results.length,pageCount);
    find('movieGrid').querySelectorAll('img').forEach(image => image.addEventListener('error', () => image.remove(), {once:true}));
  }
  function renderDetail(id) {
    const movie = library.movies.find(item => item.id === id);
    wall.hidden = true; detail.hidden = false;
    if (!movie) { detail.innerHTML = '<a class="movie-back" href="#movies">← 返回影视墙</a><div class="movie-empty">该电影已不在最近同步的磁带目录中。</div>'; return; }
    const fields = [['导演',join(movie.directors)],['主演',join(movie.actors)],['类型',join(movie.genres)],['地区',join(movie.countries)],['语言',join(movie.languages)],['上映',movie.release_date || movie.year || '未记录'],['片长',movie.runtime || '未记录']];
    detail.innerHTML = `<a class="movie-back" href="#movies">← 返回影视墙</a><div class="movie-detail-top">${poster(movie,true)}<div class="movie-detail-info"><h2>${escape(movie.title)} <span>${escape(movie.original_title || '')}${movie.year ? ` (${movie.year})` : ''}</span></h2><div class="movie-detail-fields">${fields.map(([label,value])=>`<div><span>${label}：</span>${escape(value)}</div>`).join('')}</div><div class="movie-detail-badges"><span>${movie.tape_count} 盘磁带</span><span>${movie.version_count} 个版本</span>${movie.poster_source ? `<span>海报 · ${escape(movie.poster_source)}</span>` : ''}</div></div><aside class="movie-detail-ratings" aria-label="影片评分">${rating(movie,'douban',true)}${rating(movie,'imdb',true)}</aside></div><section class="movie-synopsis"><h3>电影简介</h3><p>${escape(movie.synopsis || '简介待补全')}</p>${sourceLinks(movie)}</section><section class="movie-resources"><div class="movie-resource-heading"><h3>所属磁带 <span>${movie.version_count} 个文件位置</span></h3><p>找到对应磁带后插入磁带机，再前往磁带播放页面。</p></div><div class="movie-resource-list">${movie.locations.map((file,index) => `<article class="movie-resource"><div class="movie-resource-tape"><strong>${escape(file.media_serial)}</strong><span>${escape(file.tape_serial || '未记录短盘号')}${file.barcode && file.barcode !== file.tape_serial ? ` · 条码 ${escape(file.barcode)}` : ''}</span><span>${escape(file.volume_name || '未记录卷名')}</span></div><div class="movie-resource-file"><strong>${escape(file.name)}</strong><code>${escape(file.tape_path)}</code><small>${escape(size(file.size))} · 目录同步 ${file.catalog_synced_at ? escape(new Date(file.catalog_synced_at).toLocaleString('zh-CN',{hour12:false})) : '未记录'}</small></div><div class="movie-resource-actions"><button type="button" data-copy-index="${index}" data-copy-field="media_serial">复制盘号</button><button type="button" data-copy-index="${index}" data-copy-field="tape_path">复制路径</button><a href="/play">磁带播放 ↗</a></div></article>`).join('')}</div><div id="movieCopyStatus" role="status" aria-live="polite"></div></section>`;
    document.title = `${movie.title} · 影视墙`;
    detail.querySelectorAll('img').forEach(image => image.addEventListener('error',()=>image.remove(),{once:true}));
    detail.querySelectorAll('[data-copy-index]').forEach(button => button.addEventListener('click',async () => {
      const value = movie.locations[Number(button.dataset.copyIndex)][button.dataset.copyField];
      try {
        if (navigator.clipboard && window.isSecureContext) await navigator.clipboard.writeText(value);
        else { const input=document.createElement('textarea');input.value=value;document.body.append(input);input.select();const ok=document.execCommand('copy');input.remove();if(!ok)throw new Error('copy'); }
        find('movieCopyStatus').textContent = '已复制';
      } catch { find('movieCopyStatus').textContent = `请手动复制：${value}`; }
    }));
  }
  async function load(force = false) {
    if (loading) return loading;
    if (library && !force) return library;
    find('movieLibraryMeta').hidden = true;
    find('movieRefresh').disabled = true;
    loading = (async()=>{
      const response=await fetch('/api/movies',{cache:'no-store'});
      const data=await response.json();
      if(!response.ok)throw new Error(data.error || `HTTP ${response.status}`);
      if(!Array.isArray(data.movies)||!Array.isArray(data.tapes))throw new Error('电影目录格式无效');
      library=data;
      const selected=find('movieTapeFilter').value, selectedGenre=find('movieGenreFilter').value;
      find('movieTapeFilter').innerHTML='<option value="">全部磁带</option>'+data.tapes.map(tape=>`<option value="${escape(tape.media_serial)}">${escape(tape.media_serial)}${tape.tape_serial ? ` · ${escape(tape.tape_serial)}` : ''}</option>`).join('');
      find('movieTapeFilter').value=selected;
      const genres=[...new Set(data.movies.flatMap(movie=>movie.genres||[]))].sort((a,b)=>a.localeCompare(b,'zh-CN'));
      find('movieGenreFilter').innerHTML='<option value="">全部类型</option>'+genres.map(genre=>`<option>${escape(genre)}</option>`).join('');
      find('movieGenreFilter').value=selectedGenre;
      return library;
    })();
    try {return await loading;} finally {loading=null;find('movieRefresh').disabled=false;}
  }
  async function onRoute() {
    if(!location.hash.startsWith('#movies'))return;
    const sequence=++routeSequence;
    const params=new URLSearchParams(location.hash.split('?')[1]||'');
    const files=params.get('view')==='files';
    const id=files?null:params.get('id');
    views.hidden=!!id;
    views.querySelectorAll('[data-movie-view]').forEach(link=>{
      const active=link.dataset.movieView===(files?'files':'posters');
      if(active)link.setAttribute('aria-current','page');else link.removeAttribute('aria-current');
    });
    wall.hidden=files||!!id;detail.hidden=!id;fileSearch.hidden=!files;
    if(files)return;
    try {
      await load();
      if(sequence!==routeSequence || !location.hash.startsWith('#movies'))return;
      if(id){renderDetail(id);window.scrollTo(0,0);}
      else {renderWall();requestAnimationFrame(()=>window.scrollTo(0,wallScroll));}
    } catch(error) {const target=id?detail:find('movieGrid');target.innerHTML=`<div class="movie-empty" role="alert">读取电影目录失败：${escape(error.message)}。请点击刷新重试。</div>`;find('movieLibraryMeta').textContent='电影目录读取失败';}
  }
  find('movieGrid').addEventListener('click',event=>{const button=event.target.closest('[data-movie-id]');if(button){wallScroll=window.scrollY;location.hash=`movies?id=${encodeURIComponent(button.dataset.movieId)}`;}});
  find('movieQuery').addEventListener('input',()=>renderWall(true));
  ['movieTapeFilter','movieGenreFilter','movieSort'].forEach(id=>find(id).addEventListener('change',()=>renderWall(true)));
  function changePage(value) {
    const page=Number(value);
    if(!Number.isInteger(page)||page<1||page===currentPage)return;
    currentPage=page;wallScroll=0;renderWall();
    const top=root.querySelector('.movie-pagination');
    top.scrollIntoView({block:'start'});
    top.querySelector('[aria-current="page"]')?.focus({preventScroll:true});
  }
  root.querySelectorAll('.movie-pagination').forEach(pager=>{
    pager.addEventListener('click',event=>{const button=event.target.closest('[data-movie-page]');if(button&&!button.disabled)changePage(button.dataset.moviePage);});
    pager.addEventListener('change',event=>{if(event.target.matches('select'))changePage(event.target.value);});
  });
  find('movieRefresh').addEventListener('click',async()=>{try{await load(true);onRoute();}catch(error){find('movieLibraryMeta').textContent=`刷新失败：${error.message}`;find('movieLibraryMeta').hidden=false;}});
  window.MovieWall={onRoute};
})();
