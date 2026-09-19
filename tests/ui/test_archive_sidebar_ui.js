#!/usr/bin/env node
'use strict';
const assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const html=fs.readFileSync(path.join(__dirname, '../../app/web/index.html'),'utf8');
for(const [,script] of html.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/g))new vm.Script(script);
function definition(name){const start=html.indexOf(`function ${name}(`);assert(start>=0,name);for(let end=html.indexOf('}',start);end>=0;end=html.indexOf('}',end+1)){const text=html.slice(start,end+1);try{new vm.Script(`(${text})`)}catch{continue}return text}throw Error(name)}
const names=['bytes','perFileReadbackProgress','archiveProgressIsReadback','getArchiveWriteProgress','getArchiveTotalProgress','getVerifyTotalProgress','updateArchiveWriteProgress','getArchiveCapacity','renderArchiveCapacity','updateArchiveTapeCapacity','updateArchiveStorage','updateArchiveQueueSummary','renderPrimaryOperationProgress'];
const source=[html.match(/\bconst jobActive=[^;]+;/)[0],html.match(/^const archiveReadbackActive=.*$/m)[0],html.match(/^let archiveTapeCapacity=.*$/m)[0],...names.map(definition),html.match(/^const renderPrimaryOperationProgressWithoutBatch=.*$/m)[0],html.match(/^renderPrimaryOperationProgress=function.*$/m)[0]].join('\n');
const nodes=new Map;
function $(id){assert.equal(html.split(`id="${id}"`).length-1,1,`unique DOM id ${id}`);if(!nodes.has(id))nodes.set(id,{hidden:false,style:{},dataset:{},textContent:'',className:'',attributes:{},setAttribute(k,v){this.attributes[k]=v},removeAttribute(k){delete this.attributes[k]}});return nodes.get(id)}
const context=vm.createContext({$,latestStaging:{count:9,used_bytes:900},taskIsRecent:j=>j?.recent===true,taskTerminalTimestamp:()=>1,shortJobError:()=>'',setJobNotice:(target,text)=>{(typeof target==='string'?$(target):target).textContent=text}});
vm.runInContext(source,context);
assert(!html.includes('<span>默认校验</span>'));
assert(!html.includes('<span>覆盖策略</span>'));
assert(html.indexOf('id="sideCount"')<html.indexOf('id="jobProgress"'));
assert.equal(html.split("updateArchiveStorage(d)").length-1,1);
assert(html.includes('updateArchiveTapeCapacity(d);tapePath=d.path'));
assert(html.includes('<div class="capacity" hidden><div class="capacity-top"><span>暂存配额</span>'),'hide duplicate quota without changing updates');
assert(html.includes('<div class="status-box" hidden><strong id="writeState">'),'hide duplicate state while retaining its DOM bindings');
const writeDialog=html.match(/<dialog[^>]*id="archiveWorkflowDialog"[\s\S]*?<\/dialog>/)[0];
assert(writeDialog.includes('<input id="fullVerify" type="checkbox"><strong>写入后完整回读校验</strong>'));
assert.equal(html.split('id="fullVerify"').length-1,1,'readback option moved, not duplicated');
for(const removed of ['stagingSafety','stagingDiskNote','tapeSpaceNote']){
 assert(!html.includes(`id="${removed}"`),`${removed} explanatory block removed`);
 assert(!html.includes(`$('${removed}')`),`${removed} has no stale DOM access`);
}

assert.equal(context.getArchiveCapacity({total:1000,free:200,used:800}).percent,80);
assert.equal(context.getArchiveCapacity({total:1000,free:0,used:1000}).percent,100);
assert.equal(context.getArchiveCapacity({total:0,free:0}).known,false);
assert.equal(context.getArchiveCapacity({total:null,free:10}).known,false);
assert.equal(context.getArchiveCapacity({total:Infinity,free:10}).known,false);
assert.equal(context.getArchiveCapacity({total:1000,free:100,used:Infinity}).percent,90);
context.updateArchiveStorage({disk_free_bytes:200,ltfs_mounted:true,current_media_serial:'TAPE-A'});
assert.equal($('diskFree').textContent,'可用 200 B');
assert.equal($('stagingDiskTrack').attributes['aria-valuenow'],undefined,'unknown is not 0%');
assert.equal($('stagingDiskPercent').textContent,'—');
assert.equal($('tapeSpacePercent').textContent,'—');
context.updateArchiveStorage({disk_total_bytes:1000,disk_used_bytes:800,disk_free_bytes:200,ltfs_mounted:true,current_media_serial:'TAPE-A',tape_capacity:{state:'available',media_serial:'TAPE-A',total:2000,used:500,free:1500,cached:false}});
assert.equal($('stagingDiskPercent').textContent,'80.0% 已用');
assert.equal($('tapeSpacePercent').textContent,'25.0% 已用');
context.updateArchiveTapeCapacity({mounted:true,media:{media_serial:'TAPE-A'},capacity:{total:2000,used:750,free:1250}});
assert.equal($('tapeSpacePercent').textContent,'25.0% 已用','late browse snapshot must not overwrite authoritative progress');
context.updateArchiveTapeCapacity({tape_capacity:{state:'pending',media_serial:'TAPE-B'}});
assert.equal($('tapeSpacePercent').textContent,'—','never carry capacity across media');
context.updateArchiveTapeCapacity({tape_capacity:{state:'unavailable'}});
assert.equal($('tapeSpaceFree').textContent,'可用 —');

const writing={status:'running',phase:'writing',job_id:'write',readback_io_mode:'o_direct',total_files:27,completed_files:2,current_index:3,current_bytes:100,current_size:200,processed_bytes:200,total_bytes:1000};
context.renderPrimaryOperationProgress({archive_job:writing});
assert.equal($('archiveQueueLabel').textContent,'写入队列文件');
assert.equal($('sideCount').textContent,'2/27 已完成 · 1000 B');
assert.equal($('archiveCurrentProgressLabel').textContent,'当前文件写入进度','future readback mode must not label writing as reading');
assert.equal($('archiveTotalPercent').textContent,'30.0%');
const verify={...writing,job_id:'verify',phase:'reading',current_bytes:50,current_index:4,completed_files:3,processed_bytes:400};
context.renderPrimaryOperationProgress({archive_job:{...writing,phase:'auto-verifying',current_bytes:0,current_size:0,processed_bytes:1000,completed_files:27},verify_job:verify});
assert.equal($('archiveQueueLabel').textContent,'回读队列文件');
assert.equal($('sideCount').textContent,'3/27 已完成 · 1000 B');
assert.equal($('archiveTotalPercent').textContent,'45.0%');
assert.equal($('archiveCurrentProgressLabel').textContent,'当前文件回读进度');
assert($('jobProgressTitle').textContent.includes('当前 4/27'));
assert.equal($('jobProgressTitle').textContent,'正在回读 · 当前 4/27 · 已完成 3 个文件');
assert.equal($('writeState').textContent,'正在完整回读校验');
context.renderPrimaryOperationProgress({verify_job:verify});
assert.equal($('jobProgress').hidden,false,'standalone verify is visible');
context.renderPrimaryOperationProgress({verify_job:verify,batch_job:{status:'failed',recent:true}});
assert($('jobProgressTitle').textContent.startsWith('正在回读'),'old terminal batch cannot obscure active verify');
context.renderPrimaryOperationProgress({verify_job:verify,batch_job:{status:'running',phase:'verifying',job_id:'batch-id'}});
assert.equal($('jobProgressTitle').textContent,'正在回读 · 当前 4/27 · 已完成 3 个文件','active batch also uses concise child progress');
context.renderPrimaryOperationProgress({verify_job:verify,batch_job:{status:'running',phase:'verifying',capacity_exhausted:true}});
assert($('jobProgressTitle').textContent.includes('磁带空间不足已记录'),'keep operational warnings');
context.renderPrimaryOperationProgress({verify_job:{...verify,status:'queued'}});
assert($('jobProgressTitle').textContent.startsWith('等待回读'),'queued task must not claim to be reading');
context.renderPrimaryOperationProgress({verify_job:{...verify,phase:'item-completed',processed_bytes:600,current_bytes:200,completed_files:4}});
assert.equal($('archiveTotalPercent').textContent,'60.0%','settled readback is not double counted');
context.renderPrimaryOperationProgress({archive_job:{...writing,phase:'pending-auto-verify',processed_bytes:1000,current_bytes:0,current_size:0}});
assert.equal($('archiveTotalProgress').hidden,true,'written bytes do not become readback completion');
context.renderPrimaryOperationProgress({});
assert.equal($('sideCount').textContent,'9 个 · 900 B');
assert.equal($('jobProgress').hidden,true);
console.log('archive sidebar UI: capacity states, media changes, live write/readback, standalone verify, queue summary and syntax passed');
module.exports={html,source};

// Read-only drive mode must disable real tape mutations while preserving navigation.
const removeButton={disabled:false,title:''},formatButton={disabled:false,textContent:'',title:''};
const roList={querySelector:()=>null,querySelectorAll:selector=>selector==='.tape-delete'?[removeButton]:[]};
const roContext=vm.createContext({$:id=>id==='tapeList'?roList:id==='tapeFormat'?formatButton:null,
 latestTapeAccess:{read_only:true,reason:'只读磁带机'},manualReviewBlockReason:()=>'',
 latestFormatJob:{status:'none'},latestStaging:{},latestEjectJob:{status:'none'},
 latestMediaState:'ready',latestDeviceDetected:true,latestLtfsMounted:false});
vm.runInContext([definition('updateTapeAccess'),definition('decorateTapeRows'),definition('updateFormatButton')].join('\n'),roContext);
roContext.decorateTapeRows();roContext.updateFormatButton();
assert.equal(removeButton.disabled,true);assert.equal(removeButton.title,'只读磁带机');
assert.equal(formatButton.disabled,true);assert.equal(formatButton.textContent,'只读模式');
roContext.updateTapeAccess({read_only:false,reason:''});
roContext.decorateTapeRows();roContext.updateFormatButton();
assert.equal(removeButton.disabled,false);assert.equal(formatButton.disabled,false);
console.log('read-only Web controls: delete and format disabled, normal mode preserved');

const configNodes={};const configContext=vm.createContext({$:id=>configNodes[id]||(configNodes[id]={}),MAX_UPLOAD_FILE_BYTES:null,bytes:n=>`${n/1024**2} MiB`});
vm.runInContext(definition('updateUploadConfiguration'),configContext);
configContext.updateUploadConfiguration({max_file_bytes:64*1024**2,import_roots:['/import']});
assert.equal(configContext.MAX_UPLOAD_FILE_BYTES,64*1024**2);
assert.equal(configNodes.uploadMaxFile.textContent,'64 MiB');assert.equal(configNodes.zipMaxFile.textContent,'64 MiB');
assert.equal(configNodes.fnosImportPath.placeholder,'例如：/import/待导入文件夹');
configContext.updateUploadConfiguration({max_file_bytes:Infinity});assert.equal(configContext.MAX_UPLOAD_FILE_BYTES,null);
assert.equal(formatButton.title,'');
console.log('Docker environment UI: effective upload limits and import path displayed');

let qrPayload=null;
const qrContext=vm.createContext({makeQr:(payload,title)=>{qrPayload=payload;return '<svg></svg>'}});
vm.runInContext(definition('catalogQr'),qrContext);
const changedAddress='https://tapes.example.org:8443/catalog/TAPE001/signed-token';
assert.equal(qrContext.catalogQr({catalog_url:changedAddress,media:{media_serial:'TAPE001'}}),'<svg></svg>');
assert.equal(qrPayload,changedAddress,'QR encoder receives the complete effective URL');
assert.throws(()=>qrContext.catalogQr({media:{media_serial:'TAPE001'}}),/缺少在线目录链接/);
console.log('cover QR: full configured catalog URL reaches encoder');
