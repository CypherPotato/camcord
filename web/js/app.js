const API = {
    async get(url) {
        const res = await fetch(url);
        if (!res.ok) throw new Error((await res.json()).error || res.statusText);
        return res.json();
    },
    async post(url, data) {
        const res = await fetch(url, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(data) });
        if (!res.ok) throw new Error((await res.json()).error || res.statusText);
        return res.json();
    },
    async put(url, data) {
        const res = await fetch(url, { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(data) });
        if (!res.ok) throw new Error((await res.json()).error || res.statusText);
        return res.json();
    },
    async del(url) {
        const res = await fetch(url, { method: 'DELETE' });
        if (!res.ok) throw new Error((await res.json()).error || res.statusText);
        return res.json();
    }
};

function toast(message, type = 'info') {
    const container = document.getElementById('toastContainer');
    const el = document.createElement('div');
    el.className = `toast ${type}`;
    el.innerHTML = `<i class="ri-${type === 'success' ? 'check' : type === 'error' ? 'error-warning' : 'information'}-line"></i> ${message}`;
    container.appendChild(el);
    setTimeout(() => el.remove(), 4000);
}

function formatBytes(bytes) {
    if (!bytes) return '0 B';
    const k = 1024;
    const sizes = ['B', 'KB', 'MB', 'GB', 'TB'];
    const i = Math.floor(Math.log(bytes) / Math.log(k));
    return parseFloat((bytes / Math.pow(k, i)).toFixed(1)) + ' ' + sizes[i];
}

function formatDate(dateStr) {
    const d = new Date(dateStr);
    return d.toLocaleString('pt-BR');
}

function formatTimecodeFromSeconds(seconds) {
    if (typeof seconds !== 'number' || !isFinite(seconds) || seconds < 0) return '';
    const total = Math.round(seconds);
    const h = Math.floor(total / 3600);
    const m = Math.floor((total % 3600) / 60);
    const s = total % 60;
    const mm = String(m).padStart(2, '0');
    const ss = String(s).padStart(2, '0');
    if (h > 0) return `${h}:${mm}:${ss}`;
    return `${mm}:${ss}`;
}

const EVENT_TYPE_ICON_MAP = {
    'Entrega': 'ri-truck-line',
    'Animal': 'ri-bear-smile-line',
    'Pessoa': 'ri-user-line',
    'Alerta': 'ri-alarm-warning-line',
};

function renderEventTypeIcons(types, iconClass = '') {
    const extraClass = iconClass ? ` ${iconClass}` : '';
    return (Array.isArray(types) ? types : []).map(type => {
        const icon = EVENT_TYPE_ICON_MAP[type];
        if (!icon) return '';
        return `<i class="${icon}${extraClass}" title="${type}"></i>`;
    }).join(' ');
}

function renderRecordingEvents(rec) {
    const icons = renderEventTypeIcons(rec.event_types);

    const count = rec.event_count || 0;
    if (!icons && !count) return '<span class="text-muted">-</span>';
    return `<button type="button" class="events-cell" title="Ver eventos" onclick="Recordings.toggleEvents(${rec.id}, this)">${icons} <span class="events-count">${count}</span></button>`;
}

const App = {
    currentPage: 'live',
    cameras: [],
    statuses: {},
    playerInstances: {},
    statusInterval: null,

    init() {
        document.querySelectorAll('.nav-item').forEach(item => {
            item.addEventListener('click', (e) => {
                e.preventDefault();
                this.navigate(item.dataset.page);
            });
        });

        document.getElementById('gridLayout').addEventListener('change', (e) => {
            document.getElementById('liveGrid').dataset.cols = e.target.value;
        });

        this.navigate('live');
        this.statusInterval = setInterval(() => this.refreshStatuses(), 3000);
    },

    navigate(page) {
        this.currentPage = page;
        document.querySelectorAll('.nav-item').forEach(n => n.classList.toggle('active', n.dataset.page === page));
        document.querySelectorAll('.page').forEach(p => p.classList.toggle('active', p.id === `page-${page}`));

        switch (page) {
            case 'live': Live.load(); break;
            case 'cameras': Cameras.load(); break;
            case 'recordings': Recordings.load(); break;
            case 'logs': Logs.load(); break;
            case 'settings': Settings.load(); break;
        }
    },

    async refreshStatuses() {
        try {
            this.statuses = await API.get('/api/streams/status');
            if (this.currentPage === 'live') Live.updateStatuses();
        } catch { }
    },

    async loadCameras() {
        try {
            this.cameras = await API.get('/api/cameras');
        } catch { this.cameras = []; }
        return this.cameras;
    }
};

const Live = {
    focusedCamId: null,
    handlersBound: false,
    playerWatchdogs: {},
    reconnectTimers: {},
    stallThresholdMs: 12000,
    watchdogIntervalMs: 3000,

    showNoSignal(camId) {
        const noSignal = document.getElementById(`nosignal-${camId}`);
        const video = document.getElementById(`video-${camId}`);
        if (noSignal) noSignal.style.display = '';
        if (video) video.style.display = 'none';
    },

    hideNoSignal(camId) {
        const noSignal = document.getElementById(`nosignal-${camId}`);
        const video = document.getElementById(`video-${camId}`);
        if (noSignal) noSignal.style.display = 'none';
        if (video) video.style.display = '';
    },

    destroyStream(camId) {
        const watchdog = this.playerWatchdogs[camId];
        if (watchdog?.timer) clearInterval(watchdog.timer);
        delete this.playerWatchdogs[camId];

        const reconnectTimer = this.reconnectTimers[camId];
        if (reconnectTimer) clearTimeout(reconnectTimer);
        delete this.reconnectTimers[camId];

        const player = App.playerInstances[camId];
        if (!player) return;

        try { player.pause?.(); } catch { }
        try { player.unload?.(); } catch { }
        try { player.detachMediaElement?.(); } catch { }
        try { player.destroy(); } catch { }
        delete App.playerInstances[camId];
    },

    destroyAllStreams() {
        const ids = new Set([
            ...Object.keys(App.playerInstances || {}),
            ...Object.keys(this.playerWatchdogs || {}),
            ...Object.keys(this.reconnectTimers || {}),
        ]);
        for (const camId of ids) {
            this.destroyStream(camId);
        }
    },

    scheduleReconnect(camId, delayMs = 3000) {
        if (this.reconnectTimers[camId]) return;

        this.showNoSignal(camId);
        this.destroyStream(camId);

        this.reconnectTimers[camId] = setTimeout(() => {
            delete this.reconnectTimers[camId];
            if (App.currentPage !== 'live') return;
            if (!document.getElementById(`video-${camId}`)) return;
            this.attachStream(camId);
        }, delayMs);
    },

    startWatchdog(camId, video) {
        const state = {
            lastTime: Number(video.currentTime) || 0,
            lastAdvanceAt: Date.now(),
            timer: null,
        };

        state.timer = setInterval(() => {
            if (App.currentPage !== 'live') return;
            if (document.hidden) return;

            const activeVideo = document.getElementById(`video-${camId}`);
            if (!activeVideo || activeVideo !== video) return;
            if (!App.playerInstances[camId]) return;

            if (activeVideo.paused) {
                activeVideo.play().catch(() => { });
                state.lastAdvanceAt = Date.now();
                return;
            }

            if (activeVideo.readyState < 2) {
                state.lastAdvanceAt = Date.now();
                return;
            }

            const now = Date.now();
            const currentTime = Number(activeVideo.currentTime) || 0;
            if (currentTime > state.lastTime + 0.01) {
                state.lastTime = currentTime;
                state.lastAdvanceAt = now;
                this.hideNoSignal(camId);
                return;
            }

            const status = App.statuses?.[camId]?.state;
            if (status && status !== 'connected' && status !== 'starting') return;

            if (now - state.lastAdvanceAt >= this.stallThresholdMs) {
                this.scheduleReconnect(camId, 1500);
            }
        }, this.watchdogIntervalMs);

        this.playerWatchdogs[camId] = state;
    },

    async load() {
        const cameras = await App.loadCameras();
        const grid = document.getElementById('liveGrid');
        const focus = document.getElementById('liveFocus');
        const empty = document.getElementById('liveEmpty');

        this.ensureHandlers();
        this.exitFocus();

        if (!cameras.length) {
            this.destroyAllStreams();
            grid.style.display = 'none';
            if (focus) focus.style.display = 'none';
            empty.style.display = '';
            return;
        }

        grid.style.display = '';
        if (focus) focus.style.display = 'none';
        empty.style.display = 'none';

        this.destroyAllStreams();
        App.playerInstances = {};

        grid.innerHTML = cameras.map(cam => `
            <div class="live-cell" data-cam="${cam.id}">
                <div class="live-cell-header">
                    <span class="live-cell-name"><i class="ri-camera-line"></i> ${cam.name}</span>
                    <span class="live-cell-status starting" id="status-${cam.id}">...</span>
                </div>
                <video id="video-${cam.id}" muted autoplay playsinline></video>
                <div class="no-signal" id="nosignal-${cam.id}" style="display:none">
                    <i class="ri-wifi-off-line"></i>
                    <span>Sem Sinal</span>
                </div>
            </div>
        `).join('');

        cameras.forEach(cam => this.attachStream(cam.id));
        App.refreshStatuses();
    },

    ensureHandlers() {
        if (this.handlersBound) return;
        this.handlersBound = true;

        const page = document.getElementById('page-live');
        if (!page) return;

        page.addEventListener('click', (e) => {
            const cell = e.target.closest('.live-cell');
            if (!cell || !page.contains(cell)) return;

            const camId = cell.dataset.cam;
            if (!camId) return;

            const focusMain = document.getElementById('liveFocusMain');
            const isInMain = focusMain ? focusMain.contains(cell) : false;

            if (this.focusedCamId && isInMain && this.focusedCamId === camId) {
                this.exitFocus();
                return;
            }

            this.enterFocus(camId);
        });
    },

    enterFocus(camId) {
        const grid = document.getElementById('liveGrid');
        const focus = document.getElementById('liveFocus');
        const focusMain = document.getElementById('liveFocusMain');
        const focusThumbs = document.getElementById('liveFocusThumbs');
        if (!grid || !focus || !focusMain || !focusThumbs) return;

        const allCells = this.collectAllLiveCells();
        const selected = allCells.find(c => c.dataset.cam === camId);
        if (!selected) return;

        focusMain.innerHTML = '';
        focusThumbs.innerHTML = '';

        focusMain.appendChild(selected);

        for (const cell of allCells) {
            if (cell === selected) continue;
            focusThumbs.appendChild(cell);
        }

        grid.style.display = 'none';
        focus.style.display = 'flex';
        this.focusedCamId = camId;
    },

    exitFocus() {
        const grid = document.getElementById('liveGrid');
        const focus = document.getElementById('liveFocus');
        const focusMain = document.getElementById('liveFocusMain');
        const focusThumbs = document.getElementById('liveFocusThumbs');
        if (!grid || !focus || !focusMain || !focusThumbs) return;

        const allCells = this.collectAllLiveCells();
        if (!allCells.length) {
            focusMain.innerHTML = '';
            focusThumbs.innerHTML = '';
            this.focusedCamId = null;
            return;
        }

        grid.innerHTML = '';
        const cellById = new Map(allCells.map(c => [c.dataset.cam, c]));
        for (const cam of App.cameras) {
            const el = cellById.get(cam.id);
            if (el) grid.appendChild(el);
        }

        focusMain.innerHTML = '';
        focusThumbs.innerHTML = '';
        focus.style.display = 'none';
        grid.style.display = '';
        this.focusedCamId = null;
    },

    collectAllLiveCells() {
        const grid = document.getElementById('liveGrid');
        const focusMain = document.getElementById('liveFocusMain');
        const focusThumbs = document.getElementById('liveFocusThumbs');

        const cells = [];
        if (grid) cells.push(...grid.querySelectorAll('.live-cell'));
        if (focusMain) cells.push(...focusMain.querySelectorAll('.live-cell'));
        if (focusThumbs) cells.push(...focusThumbs.querySelectorAll('.live-cell'));
        return cells;
    },

    attachStream(camId) {
        const video = document.getElementById(`video-${camId}`);
        const src = `/live/${camId}`;

        if (!video) return;
        this.destroyStream(camId);

        if (mpegts.isSupported()) {
            const player = mpegts.createPlayer({
                type: 'mpegts',
                isLive: true,
                url: src,
            }, {
                liveBufferLatencyChasing: true,
                liveBufferLatencyMaxLatency: 3,
                liveBufferLatencyMinRemain: 0.5,
            });
            player.attachMediaElement(video);
            player.load();
            player.play().catch(() => { });
            this.hideNoSignal(camId);

            player.on(mpegts.Events.ERROR, () => {
                this.scheduleReconnect(camId, 3000);
            });

            App.playerInstances[camId] = player;
            this.startWatchdog(camId, video);
        }
    },

    updateStatuses() {
        for (const [camId, status] of Object.entries(App.statuses)) {
            const el = document.getElementById(`status-${camId}`);
            if (!el) continue;
            el.className = `live-cell-status ${status.state}`;
            const labels = {
                connected: 'Online', reconnecting: 'Reconectando',
                error: 'Erro', stopped: 'Parado', starting: 'Iniciando'
            };
            el.textContent = labels[status.state] || status.state;
        }
    }
};

const Cameras = {
    async load() {
        const cameras = await App.loadCameras();
        const body = document.getElementById('camerasBody');
        const empty = document.getElementById('camerasEmpty');
        const table = document.getElementById('camerasTable');

        if (!cameras.length) {
            table.style.display = 'none';
            empty.style.display = '';
            return;
        }

        table.style.display = '';
        empty.style.display = 'none';

        await App.refreshStatuses();

        body.innerHTML = cameras.map(cam => {
            const st = App.statuses[cam.id];
            const state = st ? st.state : 'stopped';
            const badgeClass = { connected: 'success', reconnecting: 'warning', error: 'danger', stopped: 'muted', starting: 'info' }[state] || 'muted';
            const stateLabel = { connected: 'Online', reconnecting: 'Reconectando', error: 'Erro', stopped: 'Parado', starting: 'Iniciando' }[state] || state;

            return `<tr>
                <td><strong>${cam.name}</strong></td>
                <td><span class="url-text">${cam.rtsp_url}</span></td>
                <td><span class="badge badge-${badgeClass}">${stateLabel}</span></td>
                <td>
                    <div class="cell-actions">
                        <button class="btn-icon" title="Editar" onclick="Cameras.edit('${cam.id}')"><i class="ri-edit-line"></i></button>
                        <button class="btn-icon" title="${state === 'stopped' ? 'Iniciar' : 'Parar'}" onclick="Cameras.toggleStream('${cam.id}', '${state}')">
                            <i class="ri-${state === 'stopped' ? 'play' : 'stop'}-line"></i>
                        </button>
                        <button class="btn-icon danger" title="Excluir" onclick="Cameras.remove('${cam.id}')"><i class="ri-delete-bin-line"></i></button>
                    </div>
                </td>
            </tr>`;
        }).join('');
    },

    showForm(cam = null) {
        document.getElementById('cameraModalTitle').textContent = cam ? 'Editar Câmera' : 'Nova Câmera';
        document.getElementById('camId').value = cam ? cam.id : '';
        document.getElementById('camName').value = cam ? cam.name : '';
        document.getElementById('camUrl').value = cam ? cam.rtsp_url : '';
        document.getElementById('camEnabled').checked = cam ? cam.enabled : true;
        document.getElementById('cameraModal').classList.add('active');
    },

    hideForm() {
        document.getElementById('cameraModal').classList.remove('active');
    },

    async edit(id) {
        try {
            const cam = await API.get(`/api/cameras/${id}`);
            this.showForm(cam);
        } catch (e) { toast(e.message, 'error'); }
    },

    async save(e) {
        e.preventDefault();
        const id = document.getElementById('camId').value;
        const data = {
            name: document.getElementById('camName').value,
            rtsp_url: document.getElementById('camUrl').value,
            enabled: document.getElementById('camEnabled').checked,
        };

        try {
            if (id) {
                await API.put(`/api/cameras/${id}`, data);
                toast('Câmera atualizada', 'success');
            } else {
                await API.post('/api/cameras', data);
                toast('Câmera adicionada', 'success');
            }
            this.hideForm();
            this.load();
        } catch (e) { toast(e.message, 'error'); }
    },

    async remove(id) {
        if (!confirm('Tem certeza que deseja excluir esta câmera?')) return;
        try {
            await API.del(`/api/cameras/${id}`);
            toast('Câmera removida', 'success');
            this.load();
        } catch (e) { toast(e.message, 'error'); }
    },

    async toggleStream(id, currentState) {
        try {
            if (currentState === 'stopped') {
                await API.post(`/api/streams/${id}/start`);
                toast('Stream iniciado', 'info');
            } else {
                await API.post(`/api/streams/${id}/stop`);
                toast('Stream parado', 'info');
            }
            setTimeout(() => this.load(), 500);
        } catch (e) { toast(e.message, 'error'); }
    }
};

const Recordings = {
    page: 0,
    limit: 30,
    viewMode: 'events',
    lastData: null,
    eventsByRecording: {},
    selectedModalEventIndex: null,
    modalEventsChunkSize: 5,
    modalEventsSorted: [],
    modalEventsRendered: 0,
    modalEventsRecording: null,

    setView(mode = 'list') {
        this.viewMode = mode === 'events' ? 'events' : 'list';
        this.syncViewUI();
    },

    syncViewUI() {
        const isEventsView = this.viewMode === 'events';
        const listView = document.getElementById('recordingsListView');
        const eventsView = document.getElementById('recordingsEventsView');

        if (listView) listView.style.display = isEventsView ? 'none' : '';
        if (eventsView) eventsView.style.display = isEventsView ? 'block' : 'none';

        document.querySelectorAll('#page-recordings [data-recordings-view]').forEach(tab => {
            tab.classList.toggle('active', tab.dataset.recordingsView === this.viewMode);
        });
    },

    getViewLink(rec) {
        if (rec.remote_link && /^https?:\/\//i.test(rec.remote_link)) return rec.remote_link;
        return `/api/recordings/${rec.id}/view`;
    },

    getDownloadLink(rec) {
        if (rec.remote_link && /^https?:\/\//i.test(rec.remote_link)) return rec.remote_link;
        return `/api/recordings/${rec.id}/download`;
    },

    getEventThumbLink(rec, seconds) {
        const base = this.getViewLink(rec);
        const time = Number(seconds);
        if (!isFinite(time) || time < 0) return base;
        const marker = Math.max(time - 0.2, 0).toFixed(2);
        return `${base}#t=${marker}`;
    },

    findRecordingById(id) {
        const recordings = this.lastData?.recordings;
        if (!Array.isArray(recordings)) return null;
        return recordings.find(rec => String(rec.id) === String(id)) || null;
    },

    async load(page = 0) {
        this.page = page;
        const cameraId = document.getElementById('recCameraFilter').value;
        const from = document.getElementById('recDateFrom').value;
        const to = document.getElementById('recDateTo').value;
        const onlyWithEvents = !!document.getElementById('recOnlyWithEvents')?.checked;
        const offset = page * this.limit;

        try {
            let url = `/api/recordings?limit=${this.limit}&offset=${offset}`;
            if (cameraId) url += `&camera_id=${cameraId}`;
            if (from) url += `&from=${from}`;
            if (to) url += `&to=${to}`;
            if (onlyWithEvents) url += `&events_only=1`;

            const data = await API.get(url);
            this.render(data);
        } catch (e) { toast(e.message, 'error'); }

        this.loadCameraFilter();
        this.loadDiskUsage();
    },

    async loadCameraFilter() {
        const cameras = await App.loadCameras();
        const select = document.getElementById('recCameraFilter');
        const current = select.value;
        select.innerHTML = '<option value="">Todas as câmeras</option>' +
            cameras.map(c => `<option value="${c.id}" ${String(c.id) === String(current) ? 'selected' : ''}>${c.name}</option>`).join('');
    },

    async loadDiskUsage() {
        try {
            const data = await API.get('/api/recordings/disk-usage');
            document.getElementById('diskUsage').innerHTML = `<i class="ri-hard-drive-3-line"></i> ${formatBytes(data.total_size)} (${data.file_count} arquivos)`;
        } catch { }
    },

    render(data) {
        this.lastData = data;
        this.syncViewUI();

        const recordings = Array.isArray(data?.recordings) ? data.recordings : [];
        this.renderTable(recordings);
        this.renderEventsGrid(recordings);
        this.renderPagination(data?.total || 0);
    },

    renderTable(recordings) {
        const body = document.getElementById('recordingsBody');
        if (!body) return;

        body.innerHTML = recordings.map(rec => `
            <tr>
                <td>${rec.camera_name || rec.camera_id}</td>
                <td>${formatDate(rec.start_time)}</td>
                <td><span class="url-text">${rec.file_name}</span></td>
                <td>${formatBytes(rec.file_size)}</td>
                <td>${renderRecordingEvents(rec)}</td>
                <td>${rec.synced ? '<span class="badge badge-success">Sim</span>' : '<span class="badge badge-muted">Não</span>'}</td>
                <td>
                    <div class="cell-actions">
                        <a href="${this.getViewLink(rec)}" target="_blank" class="btn-icon" title="Visualizar"><i class="ri-eye-line"></i></a>
                        <a href="${this.getDownloadLink(rec)}" class="btn-icon" title="Download"><i class="ri-download-line"></i></a>
                        <button class="btn-icon danger" title="Excluir" onclick="Recordings.remove(${rec.id})"><i class="ri-delete-bin-line"></i></button>
                    </div>
                </td>
            </tr>
        `).join('');
    },

    renderEventsGrid(recordings) {
        const grid = document.getElementById('recordingsEventsGrid');
        if (!grid) return;

        if (!recordings.length) {
            grid.innerHTML = `<div class="empty-state recordings-events-empty"><i class="ri-notification-off-line"></i><h3>Nenhum evento encontrado</h3><p>Ajuste os filtros para exibir gravações com eventos detectados.</p></div>`;
            return;
        }

        grid.innerHTML = recordings.map(rec => {
            const eventCount = Number(rec.event_count) || 0;
            let eventIcons = renderEventTypeIcons(rec.event_types, 'recording-event-icon');
            if (!eventIcons && eventCount > 0) {
                eventIcons = '<i class="ri-information-line recording-event-icon" title="Evento"></i>';
            }

            const viewLink = this.getViewLink(rec);
            const downloadLink = this.getDownloadLink(rec);

            return `<article class="recording-event-card" onclick="Recordings.openEventModal(${rec.id})">
                <div class="recording-event-thumb">
                    <video src="${viewLink}" muted playsinline preload="metadata"></video>
                    <div class="recording-event-overlay">
                        <div class="recording-event-icons">${eventIcons || '<span class="text-muted">Sem eventos</span>'}</div>
                        <span class="recording-event-count-badge"><i class="ri-notification-3-line"></i>${eventCount}</span>
                    </div>
                </div>
                <div class="recording-event-content">
                    <div class="recording-event-top">
                        <span class="recording-event-camera">${rec.camera_name || rec.camera_id || 'Câmera'}</span>
                        <span class="recording-event-date">${formatDate(rec.start_time)}</span>
                    </div>
                    <span class="recording-event-file" title="${rec.file_name || ''}">${rec.file_name || '-'}</span>
                    <div class="recording-event-meta">
                        <span>${formatBytes(rec.file_size)}</span>
                        ${rec.synced ? '<span class="badge badge-success">Sincronizado</span>' : '<span class="badge badge-muted">Não sincronizado</span>'}
                    </div>
                    <div class="recording-event-actions">
                        <a href="${viewLink}" target="_blank" class="btn-icon" title="Visualizar" onclick="event.stopPropagation()"><i class="ri-eye-line"></i></a>
                        <a href="${downloadLink}" class="btn-icon" title="Download" onclick="event.stopPropagation()"><i class="ri-download-line"></i></a>
                        <button class="btn-icon danger" title="Excluir" onclick="event.stopPropagation();Recordings.remove(${rec.id})"><i class="ri-delete-bin-line"></i></button>
                    </div>
                </div>
            </article>`;
        }).join('');
    },

    async openEventModal(id) {
        const rec = this.findRecordingById(id);
        if (!rec) {
            toast('Gravação não encontrada.', 'error');
            return;
        }

        const modal = document.getElementById('recordingEventsModal');
        const title = document.getElementById('recordingEventsModalTitle');
        const meta = document.getElementById('recordingEventsModalMeta');
        const video = document.getElementById('recordingEventsVideo');
        const list = document.getElementById('recordingEventsList');

        if (!modal || !video || !list) return;

        this.selectedModalEventIndex = null;
        this.modalEventsRecording = rec;
        this.modalEventsSorted = [];
        this.modalEventsRendered = 0;
        if (title) {
            title.innerHTML = `<i class="ri-film-line"></i> ${rec.camera_name || rec.camera_id || 'Câmera'}`;
        }
        if (meta) {
            meta.textContent = `${formatDate(rec.start_time)} • ${rec.file_name || '-'} • ${formatBytes(rec.file_size)}`;
        }

        video.src = this.getViewLink(rec);
        video.currentTime = 0;
        list.innerHTML = '<span class="recordings-modal-empty">Carregando eventos...</span>';
        list.onscroll = () => this.onModalEventsScroll();
        modal.classList.add('active');

        await this.loadEventsForModal(rec);
    },

    closeEventModal() {
        const modal = document.getElementById('recordingEventsModal');
        const video = document.getElementById('recordingEventsVideo');
        const list = document.getElementById('recordingEventsList');

        this.selectedModalEventIndex = null;
        this.modalEventsRecording = null;
        this.modalEventsSorted = [];
        this.modalEventsRendered = 0;
        if (modal) modal.classList.remove('active');
        if (video) {
            video.pause();
            video.removeAttribute('src');
            video.load();
        }
        if (list) {
            list.innerHTML = '';
            list.onscroll = null;
        }
    },

    onModalEventsScroll() {
        const list = document.getElementById('recordingEventsList');
        if (!list) return;
        if (this.modalEventsRendered >= this.modalEventsSorted.length) return;

        const nearBottom = list.scrollTop + list.clientHeight >= list.scrollHeight - 80;
        if (!nearBottom) return;

        this.renderNextModalEventsChunk();
    },

    ensureModalEventsViewportFilled() {
        const list = document.getElementById('recordingEventsList');
        if (!list) return;

        let guard = 0;
        while (this.modalEventsRendered < this.modalEventsSorted.length && list.scrollHeight <= list.clientHeight + 2 && guard < 20) {
            this.renderNextModalEventsChunk();
            guard += 1;
        }
    },

    renderNextModalEventsChunk() {
        const list = document.getElementById('recordingEventsList');
        const rec = this.modalEventsRecording;
        if (!list || !rec) return;

        const start = this.modalEventsRendered;
        if (start >= this.modalEventsSorted.length) return;

        const end = Math.min(start + this.modalEventsChunkSize, this.modalEventsSorted.length);
        const html = this.modalEventsSorted.slice(start, end)
            .map((ev, offset) => this.renderModalEventItem(rec, ev, start + offset))
            .join('');

        list.insertAdjacentHTML('beforeend', html);
        this.modalEventsRendered = end;
    },

    renderModalEventItem(rec, ev, index) {
        const icon = EVENT_TYPE_ICON_MAP[ev.type] || 'ri-information-line';
        const hasTime = typeof ev.time_seconds === 'number' && isFinite(ev.time_seconds);
        const timeValue = hasTime ? Number(ev.time_seconds) : 0;
        const timeLabel = hasTime ? formatTimecodeFromSeconds(timeValue) : '--:--';
        const c = typeof ev.confidence === 'number' ? ev.confidence : null;
        const confidence = (c === null) ? '' : (c <= 1 ? `${Math.round(c * 100)}%` : `${Math.round(c)}%`);
        const summary = (ev.summary || '').trim() || 'Sem resumo';
        const action = hasTime
            ? `onclick="Recordings.seekToEvent(${timeValue}, ${index})"`
            : 'disabled';
        const thumb = hasTime
            ? `<video src="${this.getEventThumbLink(rec, timeValue)}" muted playsinline preload="metadata"></video>`
            : `<i class="ri-image-line"></i>`;

        return `<button type="button" class="recordings-modal-event" ${action}>
            <span class="recordings-modal-event-thumb">${thumb}</span>
            <span class="recordings-modal-event-main">
                <span class="recordings-modal-event-top">
                    <span class="recordings-modal-event-type"><i class="${icon}"></i> ${ev.type || 'Evento'}</span>
                    <span class="recordings-modal-event-time">${timeLabel}${confidence ? ` • ${confidence}` : ''}</span>
                </span>
                <span class="recordings-modal-event-summary">${summary}</span>
            </span>
        </button>`;
    },

    async loadEventsForModal(rec) {
        const list = document.getElementById('recordingEventsList');
        if (!list) return;

        const recordingId = rec.id;

        let events = this.eventsByRecording[recordingId];
        if (!Array.isArray(events)) {
            try {
                const data = await API.get(`/api/recordings/${recordingId}/events`);
                events = Array.isArray(data?.events) ? data.events : [];
                this.eventsByRecording[recordingId] = events;
            } catch (e) {
                list.innerHTML = `<span class="recordings-modal-empty">Erro ao carregar eventos: ${e.message}</span>`;
                return;
            }
        }

        const sorted = [...events].sort((a, b) => {
            const aTime = (typeof a.time_seconds === 'number' && isFinite(a.time_seconds)) ? a.time_seconds : Number.MAX_SAFE_INTEGER;
            const bTime = (typeof b.time_seconds === 'number' && isFinite(b.time_seconds)) ? b.time_seconds : Number.MAX_SAFE_INTEGER;
            return aTime - bTime;
        });

        if (!sorted.length) {
            list.innerHTML = '<span class="recordings-modal-empty">Nenhum evento detectado para este vídeo.</span>';
            return;
        }

        this.modalEventsRecording = rec;
        this.modalEventsSorted = sorted;
        this.modalEventsRendered = 0;
        list.innerHTML = '';

        this.renderNextModalEventsChunk();
        this.ensureModalEventsViewportFilled();
    },

    seekToEvent(seconds, index) {
        const video = document.getElementById('recordingEventsVideo');
        if (!video) return;

        const nextTime = Number(seconds);
        if (!isFinite(nextTime) || nextTime < 0) return;

        try {
            video.currentTime = nextTime;
            video.play().catch(() => { });
        } catch {
            return;
        }

        this.selectedModalEventIndex = index;
        document.querySelectorAll('.recordings-modal-event').forEach((el, currentIndex) => {
            el.classList.toggle('active', currentIndex === index);
        });
    },

    renderPagination(total) {
        const totalPages = Math.ceil(total / this.limit);
        const pag = document.getElementById('recordingsPagination');
        if (!pag) return;

        if (totalPages <= 1) {
            pag.innerHTML = '';
            return;
        }

        let html = `<button ${this.page === 0 ? 'disabled' : ''} onclick="Recordings.load(${this.page - 1})"><i class="ri-arrow-left-s-line"></i></button>`;
        html += `<span>${this.page + 1} / ${totalPages}</span>`;
        html += `<button ${this.page >= totalPages - 1 ? 'disabled' : ''} onclick="Recordings.load(${this.page + 1})"><i class="ri-arrow-right-s-line"></i></button>`;
        pag.innerHTML = html;
    },

    async remove(id) {
        if (!confirm('Excluir esta gravação?')) return;
        try {
            await API.del(`/api/recordings/${id}`);
            toast('Gravação removida', 'success');
            delete this.eventsByRecording[id];
            this.load(this.page);
        } catch (e) { toast(e.message, 'error'); }
    },

    async openFolder() {
        try {
            await API.post('/api/recordings/open-folder');
        } catch (e) {
            toast(e.message, 'error');
        }
    },

    async toggleEvents(id, btn) {
        const row = btn.closest('tr');
        if (!row) return;

        const next = row.nextElementSibling;
        if (next && next.classList.contains('events-details-row') && next.dataset.recId === String(id)) {
            next.remove();
            return;
        }

        btn.disabled = true;
        let data;
        try {
            data = await API.get(`/api/recordings/${id}/events`);
        } catch (e) {
            toast(e.message, 'error');
            return;
        } finally {
            btn.disabled = false;
        }

        const events = Array.isArray(data?.events) ? data.events : [];

        const html = events.length
            ? `<div class="events-details">
                ${events.map(ev => {
                const icon = EVENT_TYPE_ICON_MAP[ev.type] || 'ri-information-line';
                const hasTime = typeof ev.time_seconds === 'number' && isFinite(ev.time_seconds);
                const timeLabel = hasTime ? ` • ${formatTimecodeFromSeconds(ev.time_seconds)}` : '';
                const c = typeof ev.confidence === 'number' ? ev.confidence : null;
                const pct = (c === null) ? '' : (c <= 1 ? ` • ${Math.round(c * 100)}%` : ` • ${Math.round(c)}%`);
                const why = (ev.why_relevant || '').trim();
                return `<div class="events-details-item">
                    <div class="events-details-title"><i class="${icon}"></i> <strong>${ev.type || 'Evento'}</strong>${timeLabel}${pct}</div>
                        <div class="events-details-summary">${ev.summary || ''}${why ? ` <span class="text-muted">(${why})</span>` : ''}</div>
                    </div>`;
            }).join('')}
            </div>`
            : `<div class="events-details"><span class="text-muted">Nenhum evento detectado.</span></div>`;

        const detailsRow = document.createElement('tr');
        detailsRow.className = 'events-details-row';
        detailsRow.dataset.recId = String(id);

        const cell = document.createElement('td');
        cell.colSpan = 7;
        cell.innerHTML = html;
        detailsRow.appendChild(cell);

        row.parentNode.insertBefore(detailsRow, row.nextSibling);
    }
};

const Logs = {
    page: 0,
    limit: 100,

    async load(page = 0) {
        this.page = page;
        const levelEl = document.getElementById('logLevelFilter');
        const sourceEl = document.getElementById('logSourceFilter');

        const level = levelEl.value;
        const source = sourceEl.value;
        const offset = page * this.limit;

        try {
            let url = `/api/logs?limit=${this.limit}&offset=${offset}`;
            if (level) url += `&level=${level}`;
            if (source) url += `&source=${encodeURIComponent(source)}`;

            const data = await API.get(url);
            this.render(data);
        } catch (e) { toast(e.message, 'error'); }
    },

    render(data) {
        const container = document.getElementById('logsContainer');
        container.innerHTML = data.logs.map(log => `
            <div class="log-entry">
                <span class="log-time">${formatDate(log.timestamp)}</span>
                <span class="log-level ${log.level}">${log.level}</span>
                <span class="log-source">${log.source}</span>
                <span class="log-message">${log.message}${log.details ? ' <span style="color:var(--text-muted)">| ' + log.details + '</span>' : ''}</span>
            </div>
        `).join('');

        const totalPages = Math.ceil(data.total / this.limit);
        const pag = document.getElementById('logsPagination');
        if (totalPages <= 1) { pag.innerHTML = ''; return; }

        let html = `<button ${this.page === 0 ? 'disabled' : ''} onclick="Logs.load(${this.page - 1})"><i class="ri-arrow-left-s-line"></i></button>`;
        html += `<span>${this.page + 1} / ${totalPages}</span>`;
        html += `<button ${this.page >= totalPages - 1 ? 'disabled' : ''} onclick="Logs.load(${this.page + 1})"><i class="ri-arrow-right-s-line"></i></button>`;
        pag.innerHTML = html;
    },

    async clear() {
        if (!confirm('Limpar todos os logs?')) return;
        try {
            const res = await API.del('/api/logs');
            toast(`Logs limpos (${res.deleted || 0})`, 'success');
            this.load(0);
        } catch (e) {
            toast(e.message, 'error');
        }
    }
};

const Settings = {
    _lastExportJSON: '',

    _openModal(id) {
        const el = document.getElementById(id);
        if (!el) return;
        el.classList.add('active');
    },

    _closeModal(id) {
        const el = document.getElementById(id);
        if (!el) return;
        el.classList.remove('active');
    },

    async load() {
        try {
            const settings = await API.get('/api/settings');
            document.getElementById('settRetentionDays').value = settings.retention_days || '30';
            const segEl = document.getElementById('settSegmentDuration');
            const segVal = settings.segment_duration_seconds || '900';
            segEl.value = segVal;
            if (segEl.value !== segVal) {
                segEl.value = '900';
            }
            document.getElementById('settFFmpegThreads').value = settings.ffmpeg_threads || '1';
            document.getElementById('settLogDebug').checked = settings.log_debug === 'true';
            document.getElementById('settRcloneEnabled').checked = settings.rclone_enabled === 'true';
            document.getElementById('settRcloneRemotePath').value = settings.rclone_remote_path || '';
            document.getElementById('settRcloneSchedule').value = settings.rclone_schedule_minutes || '60';
            document.getElementById('settLLMEnabled').checked = settings.llm_enabled === 'true';
            document.getElementById('settLLMEndpoint').value = settings.llm_endpoint || 'https://inference.aivax.net/api/v1/chat/completions';
            document.getElementById('settLLMModel').value = settings.llm_model || 'gpt-5-mini-2025-08-07';
            document.getElementById('settLLMApiKey').value = settings.llm_api_key || '';
            document.getElementById('settLLMMaxAttempts').value = settings.llm_json_healing_max_attempts || '5';
            this.loadRemotes(settings.rclone_remote);
        } catch (e) { toast(e.message, 'error'); }
    },

    _filterExportableSettings(settings) {
        const src = settings && typeof settings === 'object' ? settings : {};
        const out = {};
        for (const [k, v] of Object.entries(src)) {
            if (typeof k !== 'string') continue;
            if (k.startsWith('rclone_')) continue;
            out[k] = v;
        }
        return out;
    },

    _normalizeSettingValue(value) {
        if (value === null || value === undefined) return null;
        if (typeof value === 'string') return value;
        if (typeof value === 'boolean') return value ? 'true' : 'false';
        if (typeof value === 'number' && isFinite(value)) return String(value);
        return String(value);
    },

    async _copyToClipboard(text) {
        if (navigator?.clipboard?.writeText) {
            await navigator.clipboard.writeText(text);
            return;
        }

        const ta = document.createElement('textarea');
        ta.value = text;
        ta.setAttribute('readonly', '');
        ta.style.position = 'fixed';
        ta.style.left = '-9999px';
        ta.style.top = '0';
        document.body.appendChild(ta);
        ta.select();
        document.execCommand('copy');
        document.body.removeChild(ta);
    },

    async exportConfig() {
        try {
            const [cameras, settings] = await Promise.all([
                API.get('/api/cameras'),
                API.get('/api/settings'),
            ]);

            const payload = {
                version: 1,
                exported_at: new Date().toISOString(),
                cameras: (Array.isArray(cameras) ? cameras : []).map(c => ({
                    name: c?.name || '',
                    rtsp_url: c?.rtsp_url || '',
                    enabled: !!c?.enabled,
                })).filter(c => c.name && c.rtsp_url),
                settings: this._filterExportableSettings(settings),
            };

            const json = JSON.stringify(payload, null, 2);
            this._lastExportJSON = json;

            const out = document.getElementById('configExportText');
            if (out) out.value = json;
            this._openModal('configExportModal');
            setTimeout(() => {
                try {
                    if (out) {
                        out.focus();
                        out.select();
                    }
                } catch { }
            }, 50);

            try {
                await this._copyToClipboard(json);
                toast('Config exportada (copiada para a área de transferência)', 'success');
            } catch {
                toast('Config exportada', 'success');
            }
        } catch (e) {
            toast(e.message, 'error');
        }
    },

    async importConfig() {
        const ta = document.getElementById('configImportText');
        const confirmEl = document.getElementById('configImportConfirm');
        const btn = document.getElementById('configImportBtn');

        if (ta) ta.value = '';
        if (confirmEl) confirmEl.checked = false;
        if (btn) btn.disabled = true;

        this._openModal('configImportModal');
        setTimeout(() => {
            try { ta?.focus(); } catch { }
        }, 50);
    },

    closeExportModal() {
        this._closeModal('configExportModal');
    },

    closeImportModal() {
        this._closeModal('configImportModal');
    },

    async copyExportConfig() {
        const text = document.getElementById('configExportText')?.value || this._lastExportJSON || '';
        if (!text.trim()) {
            toast('Nada para copiar', 'error');
            return;
        }

        try {
            await this._copyToClipboard(text);
            toast('Copiado para a área de transferência', 'success');
        } catch {
            toast('Falha ao copiar', 'error');
        }
    },

    onImportModalInput() {
        const raw = document.getElementById('configImportText')?.value || '';
        const confirmEl = document.getElementById('configImportConfirm');
        const btn = document.getElementById('configImportBtn');
        if (!btn) return;
        btn.disabled = !(raw.trim().length > 0 && !!confirmEl?.checked);
    },

    async doImportFromModal() {
        const ta = document.getElementById('configImportText');
        const raw = ta?.value || '';
        if (!raw.trim()) {
            toast('Cole um JSON primeiro', 'error');
            return;
        }

        let parsed;
        try {
            parsed = JSON.parse(raw);
        } catch {
            toast('JSON inválido', 'error');
            return;
        }

        const cameras = Array.isArray(parsed?.cameras) ? parsed.cameras : null;
        const settings = (parsed?.settings && typeof parsed.settings === 'object') ? parsed.settings : null;
        if (!cameras && !settings) {
            toast('JSON sem campos "cameras" ou "settings"', 'error');
            return;
        }

        const btn = document.getElementById('configImportBtn');
        if (btn) btn.disabled = true;

        try {
            if (cameras) {
                const existing = await API.get('/api/cameras');
                const list = Array.isArray(existing) ? existing : [];
                for (const cam of list) {
                    if (!cam?.id) continue;
                    await API.del(`/api/cameras/${cam.id}`);
                }

                for (const cam of cameras) {
                    const name = (cam?.name || '').trim();
                    const rtsp = (cam?.rtsp_url || '').trim();
                    if (!name || !rtsp) continue;
                    await API.post('/api/cameras', {
                        name,
                        rtsp_url: rtsp,
                        enabled: !!cam?.enabled,
                    });
                }
            }

            if (settings) {
                const filtered = this._filterExportableSettings(settings);
                const out = {};
                for (const [k, v] of Object.entries(filtered)) {
                    const normalized = this._normalizeSettingValue(v);
                    if (normalized === null) continue;
                    out[k] = normalized;
                }
                if (Object.keys(out).length) {
                    await API.put('/api/settings', out);
                }
            }

            this.closeImportModal();
            toast('Config importada', 'success');
            await this.load();
            await App.loadCameras();
            if (App.currentPage === 'live') Live.load();
            if (App.currentPage === 'cameras') Cameras.load();
        } catch (e) {
            toast(e.message, 'error');
        } finally {
            this.onImportModalInput();
        }
    },

    async loadRemotes(current) {
        const select = document.getElementById('settRcloneRemote');
        try {
            const data = await API.get('/api/settings/rclone/remotes');
            select.innerHTML = '<option value="">Selecione...</option>' +
                data.remotes.map(r => `<option value="${r}" ${r === current ? 'selected' : ''}>${r}</option>`).join('');
        } catch {
            select.innerHTML = '<option value="">rclone não encontrado</option>';
            if (current) {
                select.innerHTML += `<option value="${current}" selected>${current}</option>`;
            }
        }
    },

    async save() {
        const settings = {
            retention_days: document.getElementById('settRetentionDays').value,
            segment_duration_seconds: document.getElementById('settSegmentDuration').value,
            log_debug: document.getElementById('settLogDebug').checked ? 'true' : 'false',
            rclone_enabled: document.getElementById('settRcloneEnabled').checked ? 'true' : 'false',
            rclone_remote: document.getElementById('settRcloneRemote').value,
            rclone_remote_path: document.getElementById('settRcloneRemotePath').value,
            rclone_schedule_minutes: document.getElementById('settRcloneSchedule').value,
            ffmpeg_threads: document.getElementById('settFFmpegThreads').value,
            llm_enabled: document.getElementById('settLLMEnabled').checked ? 'true' : 'false',
            llm_endpoint: document.getElementById('settLLMEndpoint').value,
            llm_model: document.getElementById('settLLMModel').value,
            llm_api_key: document.getElementById('settLLMApiKey').value,
            llm_json_healing_max_attempts: document.getElementById('settLLMMaxAttempts').value,
        };

        try {
            await API.put('/api/settings', settings);
            toast('Configurações salvas', 'success');
        } catch (e) { toast(e.message, 'error'); }
    },

    async testRclone() {
        try {
            const data = await API.post('/api/settings/rclone/test');
            toast('Conexão rclone OK', 'success');
        } catch (e) { toast('Falha: ' + e.message, 'error'); }
    }
};

document.addEventListener('DOMContentLoaded', () => App.init());
