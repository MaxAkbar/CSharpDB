import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import {randomUUID} from 'node:crypto';

const script = fs.readFileSync(new URL('../../src/CSharpDB.Admin/wwwroot/js/sqlWorkspace.js', import.meta.url), 'utf8');

// Model the native compare-and-swap contract, including a different writer
// winning on the first save. The same document operations run inside IndexedDB.
function profile() {
    const docs = new Map(), bridge = new EventTarget();
    let conflict;
    bridge.postMessage = request => queueMicrotask(() => {
        const current = docs.get(request.key) ?? {version:0, doc:null};
        let result = current;
        if ('doc' in request) {
            if (conflict) {
                docs.set(request.key, {version:current.version+1,doc:conflict});
                conflict = undefined;
                result = {saved:false};
            } else if (request.version === current.version) {
                docs.set(request.key,{version:current.version+1,doc:structuredClone(request.doc)});
                result = {saved:true};
            } else result = {saved:false};
        }
        bridge.dispatchEvent(new MessageEvent('message',{data:{type:'sql-workspace-result',requestId:request.requestId,result:structuredClone(result)}}));
    });
    const window = {chrome:{webview:bridge}};
    vm.runInNewContext(script,{window, crypto:{randomUUID}, Blob,setTimeout,clearTimeout});
    return {
        async change(key,op,value) { return JSON.parse(await (await window.sqlWorkspace.change(key,op,value)).text()); },
        concurrent(doc) { conflict = doc; }
    };
}

test('retention, repeated executions, conflict retry and scope isolation',async () => {
    const p = profile();
    const now = Date.now();
    const run = (id, when) => ({id,started:new Date(when).toISOString(),sql:'SELECT repeated'});
    const existing = Array.from({length:1000},(_,i)=>run(i,now-i));
    existing.push(run('expired',now-91*86400000));
    p.concurrent({history:existing, snippets:[],paused:false});
    await p.change('a','record',run('latest',now+1));
    const history = (await p.change('a','read')).history;
    assert.equal(history.length,1000);
    assert.equal(history[0].id,'latest');
    assert.equal(history.at(-1).id,998);
    assert.equal((await p.change('b','read')).history.length,0);
    await p.change('a','pause',true);
    await p.change('a','record',run('paused',now+2));
    assert.equal((await p.change('a','read')).history[0].id,'latest');
    await p.change('a','deleteRun','latest');
    assert.equal((await p.change('a','read')).history.length,999);
    await p.change('a','clear');
    assert.equal((await p.change('a','read')).history.length,0);
});

test('snippets remain personal across database changes and support edits',async () => {
    const a = profile(),b = profile();
    await a.change('snippets','snippet',{id:1,name:'fields',sql:'a,\nb'});
    await a.change('a','clear');
    await a.change('snippets','snippet',{id:1,name:'fields',sql:'x'});
    assert.deepEqual((await a.change('snippets','read')).snippets,[{id:1,name:'fields',sql:'x'}]);
    assert.deepEqual((await b.change('snippets','read')).snippets,[]);
    await a.change('snippets','deleteSnippet',1);
    assert.deepEqual((await a.change('snippets','read')).snippets,[]);
});

test('measurements survive concurrent saves and remain personal to one scope', async () => {
    const a = profile(), b = profile();
    const first = {id:'one', name:'Before', sql:'SELECT 1', operators:[{actual:'9007199254740993'}]};
    const last = {...first, id:'two', name:'After'};
    a.concurrent({history:[], snippets:[], paused:false, measurements:[first]});
    await a.change('orders','saveMeasurement',last);
    await a.change('orders','saveMeasurement',last);
    await a.change('orders','clear');
    assert.deepEqual((await a.change('orders','read')).measurements,[last,first]);
    assert.equal((await a.change('other','read')).measurements,undefined);
    assert.equal((await b.change('orders','read')).measurements,undefined);
    await a.change('orders','deleteMeasurement',last.id);
    assert.deepEqual((await a.change('orders','read')).measurements,[first]);
});
