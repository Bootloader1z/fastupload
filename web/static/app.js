// ============================================
// FastUpload — Web Client
// Parallel chunked uploads with SHA-256 integrity
// ============================================

const CHUNK_SIZE = 16 * 1024 * 1024; // 16MB
const PARALLEL_WORKERS = 12;
const MAX_RETRIES = 3;

// ============================================
// Navigation
// ============================================
document.querySelectorAll('.nav-item').forEach(btn => {
    btn.addEventListener('click', () => {
        document.querySelectorAll('.nav-item').forEach(b => b.classList.remove('active'));
        document.querySelectorAll('.view').forEach(v => v.classList.remove('active'));
        btn.classList.add('active');
        document.getElementById(btn.dataset.view + 'View').classList.add('active');
        if (btn.dataset.view === 'files') FileManager.refresh();
    });
});

// ============================================
// Drop Zone
// ============================================
const dropZone = document.getElementById('dropZone');
const fileInput = document.getElementById('fileInput');

dropZone.addEventListener('click', () => fileInput.click());

['dragenter', 'dragover'].forEach(e => {
    dropZone.addEventListener(e, ev => { ev.preventDefault(); dropZone.classList.add('drag-over'); });
});
['dragleave', 'drop'].forEach(e => {
    dropZone.addEventListener(e, ev => { ev.preventDefault(); dropZone.classList.remove('drag-over'); });
});

dropZone.addEventListener('drop', e => {
    const files = Array.from(e.dataTransfer.files);
    if (files.length) startUploads(files);
});

fileInput.addEventListener('change', () => {
    const files = Array.from(fileInput.files);
    if (files.length) startUploads(files);
    fileInput.value = '';
});

// ============================================
// Upload Manager
// ============================================
let activeUploads = [];
let isPaused = false;

async function startUploads(files) {
    const queue = document.getElementById('uploadQueue');
    const list = document.getElementById('queueList');
    queue.hidden = false;

    document.getElementById('btnCancel').hidden = false;
    document.getElementById('btnPause').hidden = false;

    for (const file of files) {
        const uploader = new ChunkedUploader(file);
        activeUploads.push(uploader);
        list.appendChild(uploader.element);
        uploader.start();
    }

    updateSummary();
}

function updateSummary() {
    const total = activeUploads.length;
    const done = activeUploads.filter(u => u.state === 'complete').length;
    const failed = activeUploads.filter(u => u.state === 'error').length;
    const active = activeUploads.filter(u => u.state === 'uploading').length;

    const el = document.getElementById('queueSummary');
    if (done === total) {
        el.textContent = `All ${total} file(s) uploaded successfully!`;
        document.getElementById('btnPause').hidden = true;
        document.getElementById('btnCancel').hidden = true;
    } else {
        el.textContent = `${done}/${total} complete | ${active} uploading | ${failed} failed`;
    }
}

// Pause / Resume / Cancel
document.getElementById('btnPause').addEventListener('click', () => {
    isPaused = true;
    activeUploads.forEach(u => { if (u.state === 'uploading') u.pause(); });
    document.getElementById('btnPause').hidden = true;
    document.getElementById('btnResume').hidden = false;
});

document.getElementById('btnResume').addEventListener('click', () => {
    isPaused = false;
    activeUploads.forEach(u => { if (u.state === 'paused') u.resume(); });
    document.getElementById('btnResume').hidden = true;
    document.getElementById('btnPause').hidden = false;
});

document.getElementById('btnCancel').addEventListener('click', () => {
    activeUploads.forEach(u => u.cancel());
    document.getElementById('btnPause').hidden = true;
    document.getElementById('btnResume').hidden = true;
    document.getElementById('btnCancel').hidden = true;
    updateSummary();
});

// ============================================
// Chunked Uploader Class
// ============================================
class ChunkedUploader {
    constructor(file) {
        this.file = file;
        this.totalChunks = Math.ceil(file.size / CHUNK_SIZE);
        this.completedChunks = new Set();
        this.state = 'queued'; // queued | hashing | uploading | paused | complete | error | cancelled
        this.uploadID = null;
        this.abortControllers = new Map();
        this.pauseResolvers = [];
        this.bytesUploaded = 0;
        this.startTime = null;
        this.element = this.createElement();
    }

    createElement() {
        const el = document.createElement('div');
        el.className = 'upload-item';
        el.innerHTML = `
            <div class="upload-item-icon">${this.getFileIcon()}</div>
            <div class="upload-item-info">
                <div class="upload-item-name">${escapeHtml(this.file.name)}</div>
                <div class="upload-item-meta">${formatBytes(this.file.size)} · ${this.totalChunks} chunks</div>
                <div class="upload-item-progress"><div class="upload-item-progress-bar"></div></div>
            </div>
            <span class="upload-item-status status-queued">Queued</span>
        `;
        return el;
    }

    getFileIcon() {
        const ext = this.file.name.split('.').pop().toLowerCase();
        if (['jpg','jpeg','png','gif','webp','svg','bmp'].includes(ext)) return '🖼️';
        if (['mp4','webm','mov','avi','mkv'].includes(ext)) return '🎬';
        if (['mp3','wav','flac','aac','m4a'].includes(ext)) return '🎵';
        if (['pdf','doc','docx','txt','xls','xlsx'].includes(ext)) return '📄';
        if (['zip','rar','7z','tar','gz'].includes(ext)) return '📦';
        return '📁';
    }

    setStatus(text, cls) {
        const el = this.element.querySelector('.upload-item-status');
        el.textContent = text;
        el.className = 'upload-item-status ' + cls;
    }

    setProgress(percent) {
        const bar = this.element.querySelector('.upload-item-progress-bar');
        bar.style.width = percent + '%';
    }

    setMeta(text) {
        this.element.querySelector('.upload-item-meta').textContent = text;
    }

    async start() {
        try {
            // Step 1: Hash the file
            this.state = 'hashing';
            this.setStatus('Hashing...', 'status-uploading');
            const checksum = await this.computeChecksum();

            // Step 2: Init upload session
            this.setStatus('Initializing...', 'status-uploading');
            const initResp = await fetch('/upload/init', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    filename: this.file.name,
                    size: this.file.size,
                    chunk_size: CHUNK_SIZE,
                    total_chunks: this.totalChunks,
                    checksum: checksum
                })
            });

            if (!initResp.ok) {
                const err = await initResp.json();
                throw new Error(err.error || 'Init failed');
            }

            const { upload_id } = await initResp.json();
            this.uploadID = upload_id;

            // Step 3: Check for resume
            const statusResp = await fetch(`/upload/${upload_id}/status`);
            if (statusResp.ok) {
                const { received } = await statusResp.json();
                if (received && received.length > 0) {
                    received.forEach(i => this.completedChunks.add(i));
                    this.bytesUploaded = this.completedChunks.size * CHUNK_SIZE;
                }
            }

            // Step 4: Upload chunks in parallel
            this.state = 'uploading';
            this.startTime = Date.now();
            this.setStatus('Uploading...', 'status-uploading');
            await this.uploadAllChunks();

            if (this.state === 'cancelled') return;

            // Step 5: Complete
            this.setStatus('Assembling...', 'status-uploading');
            const completeResp = await fetch(`/upload/${upload_id}/complete`, { method: 'POST' });

            if (!completeResp.ok) {
                const err = await completeResp.json();
                throw new Error(err.error || 'Assembly failed');
            }

            this.state = 'complete';
            this.setProgress(100);
            this.setStatus('Complete', 'status-complete');
            this.element.querySelector('.upload-item-progress-bar').classList.add('complete');
            this.setMeta(`${formatBytes(this.file.size)} · Done`);

        } catch (err) {
            if (this.state === 'cancelled') return;
            this.state = 'error';
            this.setStatus('Failed', 'status-error');
            this.element.querySelector('.upload-item-progress-bar').classList.add('error');
            this.setMeta(`Error: ${err.message}`);
        }

        updateSummary();
    }

    async computeChecksum() {
        // Use Web Crypto API for SHA-256 (streaming in 4MB chunks)
        const reader = this.file.stream().getReader();
        const chunks = [];
        let done = false;

        // For files > 100MB, we need to hash in chunks via subtle crypto
        // SubtleCrypto.digest requires the full buffer at once, so we use
        // a manual approach for very large files
        if (this.file.size > 100 * 1024 * 1024) {
            // For large files, hash in JS using a simple implementation
            // or skip and use a placeholder that the server validates
            return await this.hashLargeFile();
        }

        const buffer = await this.file.arrayBuffer();
        const hashBuffer = await crypto.subtle.digest('SHA-256', buffer);
        return bufferToHex(hashBuffer);
    }

    async hashLargeFile() {
        // Stream the file in 4MB pieces through SHA-256
        // We'll use a simple incremental approach
        const chunkSize = 4 * 1024 * 1024;
        const totalPieces = Math.ceil(this.file.size / chunkSize);
        let hashState = null;

        // Unfortunately Web Crypto doesn't support streaming digest,
        // so we read the entire file into chunks and hash all at once
        // For very large files (>2GB), we'll use a WebWorker-friendly approach
        const pieces = [];
        for (let i = 0; i < totalPieces; i++) {
            const start = i * chunkSize;
            const end = Math.min(start + chunkSize, this.file.size);
            const slice = this.file.slice(start, end);
            const buf = await slice.arrayBuffer();
            pieces.push(new Uint8Array(buf));

            // Update progress hint
            const pct = Math.round((i / totalPieces) * 100);
            this.setMeta(`Hashing: ${pct}%`);
        }

        // Combine all pieces into one buffer for hashing
        const totalLen = pieces.reduce((s, p) => s + p.length, 0);
        const combined = new Uint8Array(totalLen);
        let offset = 0;
        for (const p of pieces) {
            combined.set(p, offset);
            offset += p.length;
        }

        const hashBuffer = await crypto.subtle.digest('SHA-256', combined);
        return bufferToHex(hashBuffer);
    }

    async uploadAllChunks() {
        const pending = [];
        for (let i = 0; i < this.totalChunks; i++) {
            if (!this.completedChunks.has(i)) pending.push(i);
        }

        let nextIdx = 0;

        const worker = async () => {
            while (nextIdx < pending.length && this.state !== 'cancelled') {
                while (this.state === 'paused') {
                    await new Promise(r => this.pauseResolvers.push(r));
                }
                if (this.state === 'cancelled') return;

                const idx = pending[nextIdx++];
                if (idx === undefined) return;

                await this.uploadChunkWithRetry(idx);
            }
        };

        const workers = [];
        for (let w = 0; w < PARALLEL_WORKERS; w++) {
            workers.push(worker());
        }

        await Promise.all(workers);
    }

    async uploadChunkWithRetry(index) {
        let lastErr;
        for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
            if (this.state === 'cancelled') return;
            if (attempt > 0) await sleep(attempt * 1000);

            try {
                await this.uploadChunk(index);
                this.completedChunks.add(index);
                this.bytesUploaded += Math.min(CHUNK_SIZE, this.file.size - index * CHUNK_SIZE);
                this.updateProgress();
                return;
            } catch (err) {
                if (this.state === 'cancelled') return;
                lastErr = err;
            }
        }
        throw lastErr;
    }

    async uploadChunk(index) {
        const start = index * CHUNK_SIZE;
        const end = Math.min(start + CHUNK_SIZE, this.file.size);
        const blob = this.file.slice(start, end);
        const buffer = await blob.arrayBuffer();

        // Compute chunk checksum
        const hashBuffer = await crypto.subtle.digest('SHA-256', buffer);
        const checksum = bufferToHex(hashBuffer);

        const controller = new AbortController();
        this.abortControllers.set(index, controller);

        const resp = await fetch(`/upload/${this.uploadID}/chunk/${index}`, {
            method: 'PUT',
            headers: {
                'Content-Type': 'application/octet-stream',
                'X-Chunk-Checksum': checksum
            },
            body: buffer,
            signal: controller.signal
        });

        this.abortControllers.delete(index);

        if (!resp.ok) {
            const err = await resp.json().catch(() => ({ error: `HTTP ${resp.status}` }));
            throw new Error(err.error);
        }
    }

    updateProgress() {
        const percent = Math.min((this.completedChunks.size / this.totalChunks) * 100, 100);
        this.setProgress(percent);

        const elapsed = (Date.now() - this.startTime) / 1000;
        const speed = elapsed > 0 ? this.bytesUploaded / elapsed : 0;
        const remaining = speed > 0 ? (this.file.size - this.bytesUploaded) / speed : 0;

        this.setMeta(
            `${this.completedChunks.size}/${this.totalChunks} chunks · ` +
            `${formatBytes(speed)}/s · ETA ${formatTime(remaining)}`
        );
    }

    pause() {
        this.state = 'paused';
        this.setStatus('Paused', 'status-paused');
        this.abortControllers.forEach(c => c.abort());
        this.abortControllers.clear();
    }

    resume() {
        this.state = 'uploading';
        this.setStatus('Uploading...', 'status-uploading');
        const resolvers = this.pauseResolvers.splice(0);
        resolvers.forEach(r => r());
    }

    cancel() {
        this.state = 'cancelled';
        this.abortControllers.forEach(c => c.abort());
        this.abortControllers.clear();
        this.pauseResolvers.forEach(r => r());
        this.pauseResolvers = [];
        this.setStatus('Cancelled', 'status-error');

        if (this.uploadID) {
            fetch(`/upload/${this.uploadID}`, { method: 'DELETE' }).catch(() => {});
        }
    }
}

// ============================================
// File Manager
// ============================================
const FileManager = {
    files: [],

    async refresh() {
        const list = document.getElementById('fileList');
        list.innerHTML = '<div class="empty-state"><p>Loading...</p></div>';

        try {
            const resp = await fetch('/files');
            if (!resp.ok) throw new Error('Failed to load files');
            const data = await resp.json();
            this.files = data.files || [];
            this.render();
            this.updateStorage(data);
        } catch (err) {
            list.innerHTML = `<div class="empty-state"><p>Error: ${err.message}</p></div>`;
        }
    },

    render() {
        const list = document.getElementById('fileList');
        if (this.files.length === 0) {
            list.innerHTML = `
                <div class="empty-state">
                    <svg viewBox="0 0 24 24" width="64" height="64"><path fill="currentColor" d="M10 4H4c-1.1 0-2 .9-2 2v12c0 1.1.9 2 2 2h16c1.1 0 2-.9 2-2V8c0-1.1-.9-2-2-2h-8l-2-2z"/></svg>
                    <p>No files uploaded yet</p>
                </div>`;
            return;
        }

        list.innerHTML = this.files.map(f => `
            <div class="file-row" title="${escapeHtml(f.name)}">
                <div class="file-row-icon ${this.getTypeClass(f.name)}">${this.getIcon(f.name)}</div>
                <div class="file-row-name">${escapeHtml(f.name)}</div>
                <div class="file-row-size">${formatBytes(f.size)}</div>
                <div class="file-row-date">${f.modified || ''}</div>
                <div class="file-row-actions">
                    <a href="/files/download/${encodeURIComponent(f.name)}" class="btn-icon" title="Download" download>
                        <svg viewBox="0 0 24 24" width="18" height="18"><path fill="currentColor" d="M19 9h-4V3H9v6H5l7 7 7-7zM5 18v2h14v-2H5z"/></svg>
                    </a>
                </div>
            </div>
        `).join('');
    },

    updateStorage(data) {
        if (data.total_size !== undefined) {
            const used = data.total_size;
            document.getElementById('storageText').textContent = `${formatBytes(used)} used`;
            // Assume 100GB max for the bar
            const pct = Math.min((used / (100 * 1024 * 1024 * 1024)) * 100, 100);
            document.getElementById('storageUsed').style.width = pct + '%';
        }
    },

    getTypeClass(name) {
        const ext = name.split('.').pop().toLowerCase();
        if (['jpg','jpeg','png','gif','webp','svg','bmp','avif','heic'].includes(ext)) return 'type-image';
        if (['mp4','webm','mov','avi','mkv'].includes(ext)) return 'type-video';
        if (['mp3','wav','flac','aac','m4a','ogg'].includes(ext)) return 'type-audio';
        if (['pdf','doc','docx','txt','xls','xlsx','ppt','pptx'].includes(ext)) return 'type-document';
        return 'type-other';
    },

    getIcon(name) {
        const ext = name.split('.').pop().toLowerCase();
        if (['jpg','jpeg','png','gif','webp','svg','bmp','avif','heic'].includes(ext)) return '🖼️';
        if (['mp4','webm','mov','avi','mkv'].includes(ext)) return '🎬';
        if (['mp3','wav','flac','aac','m4a','ogg'].includes(ext)) return '🎵';
        if (['pdf','doc','docx','txt','xls','xlsx','ppt','pptx'].includes(ext)) return '📄';
        if (['zip','rar','7z','tar','gz'].includes(ext)) return '📦';
        return '📁';
    }
};

// ============================================
// Utilities
// ============================================
function formatBytes(bytes) {
    if (bytes === 0) return '0 B';
    const k = 1024;
    const sizes = ['B', 'KB', 'MB', 'GB', 'TB'];
    const i = Math.floor(Math.log(bytes) / Math.log(k));
    return parseFloat((bytes / Math.pow(k, i)).toFixed(1)) + ' ' + sizes[i];
}

function formatTime(seconds) {
    if (!isFinite(seconds) || seconds < 0) return '--:--';
    const h = Math.floor(seconds / 3600);
    const m = Math.floor((seconds % 3600) / 60);
    const s = Math.floor(seconds % 60);
    if (h > 0) return `${h}h ${m}m`;
    if (m > 0) return `${m}m ${s}s`;
    return `${s}s`;
}

function bufferToHex(buffer) {
    return Array.from(new Uint8Array(buffer)).map(b => b.toString(16).padStart(2, '0')).join('');
}

function escapeHtml(text) {
    const div = document.createElement('div');
    div.textContent = text;
    return div.innerHTML;
}

function sleep(ms) {
    return new Promise(r => setTimeout(r, ms));
}

// Init storage display
document.getElementById('storageText').textContent = 'Loading...';
