// Both backends run the same mutation against the most recent scope document.
window.sqlWorkspace = (() => {
    let database;
    function openDatabase() {
        if (!database) database = new Promise((resolve, reject) => {
            const request = indexedDB.open('CSharpDB.SqlWorkspace', 1);
            request.onupgradeneeded = () => request.result.createObjectStore('workspace');
            request.onsuccess = () => resolve(request.result);
            request.onerror = () => { database = null; reject(request.error); };
        });
        return database;
    }
    function update(doc, op, value) {
        doc ??= { history: [], snippets: [], paused: false };
        const cutoff = Date.now() - 90 * 86400000;
        doc.history = doc.history.filter(x => Date.parse(x.started) >= cutoff);
        switch (op) {
            case 'record':
                if (!doc.paused && Date.parse(value.started) >= cutoff) {
                    doc.history = [value, ...doc.history.filter(x => x.id !== value.id)]
                        .sort((a,b) => Date.parse(b.started) - Date.parse(a.started)).slice(0,1000);
                }
                break;
            case 'pause': doc.paused = value; break;
            case 'deleteRun': doc.history = doc.history.filter(x => x.id !== value); break;
            case 'clear': doc.history = []; break;
            case 'snippet':
                doc.snippets = [value, ...doc.snippets.filter(x => x.id !== value.id)];
                break;
            case 'deleteSnippet': doc.snippets = doc.snippets.filter(x => x.id !== value); break;
            case 'saveMeasurement':
                doc.measurements = [value, ...(doc.measurements ?? []).filter(x => x.id !== value.id)];
                break;
            case 'deleteMeasurement':
                doc.measurements = (doc.measurements ?? []).filter(x => x.id !== value);
                break;
            case 'read': break;
            default: throw new Error('Unknown SQL workspace operation.');
        }
        return doc;
    }
    const browserStore = {
        async change(key, op, value) {
            const db = await openDatabase();
            return new Promise((resolve,reject) => {
                const tx = db.transaction('workspace','readwrite');
                const store = tx.objectStore('workspace');
                const request = store.get(key);
                let result;
                request.onsuccess = () => {
                    const oldCount = request.result?.history.length ?? 0;
                    result = update(request.result, op, value);
                    if (op !== 'read' || oldCount !== result.history.length) store.put(result,key);
                };
                tx.oncomplete = () => resolve(result);
                tx.onabort = () => reject(tx.error || new Error('Workspace transaction aborted.'));
            });
        }
    };
    const desktopStore = {
        async change(key, op, value) {
            for (let attempt = 0; attempt < 12; attempt++) {
                const current = await nativeRequest({key});
                const oldCount = current.doc?.history.length;
                const result = update(current.doc, op, value);
                if (op === 'read' && (oldCount ?? 0) === result.history.length) return result;
                const saved = await nativeRequest({ key, version: current.version, doc: result });
                if (saved.saved) return result;
            }
            throw new Error('Workspace changed concurrently. Try again.');
        }
    };
    function nativeRequest(payload) {
        const bridge = window.chrome.webview;
        const requestId = crypto.randomUUID();
        return new Promise((resolve,reject) => {
            const finish = () => { clearTimeout(timer); bridge.removeEventListener('message', handler); };
            const handler = event => {
                const response = event.data;
                if (response?.type !== 'sql-workspace-result' || response.requestId !== requestId) return;
                finish();
                response.error ? reject(new Error(response.error)) : resolve(response.result);
            };
            const timer = setTimeout(() => { finish(); reject(new Error('Desktop workspace timed out.')); },15000);
            bridge.addEventListener('message',handler);
            bridge.postMessage({type:'sql-workspace',requestId,...payload});
        });
    }
    return {
        async change(key,op,value) {
            const store = window.chrome?.webview ? desktopStore : browserStore;
            const result = await store.change(key,op,value);
            return new Blob([JSON.stringify(op === 'read' ? result : {history:[], snippets:[], paused:result.paused})], {type:'application/json'});
        }
    };
})();
