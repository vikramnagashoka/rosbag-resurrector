/**
 * Resurrector Bridge viewer: live plots of the topics ticked in the sidebar.
 *
 * Draws on plain canvases, so it needs no library and no internet. Messages
 * only append numbers; drawing happens in one loop for all plots, at most
 * once per frame and never for more than about a quarter of the time, so
 * clicks are answered at once however fast the data comes.
 */
'use strict';

// Eight hues that stay apart on this background, also for colour-blind
// people. A plot's 9th to 16th line repeat them dashed, and so on.
const COLORS = ['#338ced', '#e76624', '#00a888', '#d28e05', '#e24d8b', '#0aac23', '#9887ef', '#eb6263'];
const DASHES = [[], [7, 4], [2, 3], [10, 3, 2, 3]];
const SPEEDS = [0.1, 0.25, 0.5, 1, 2, 4, 8, 20];
const MAX_POINTS = 60000; // per plot: 60 s at 1 kHz
const GRID = '#2b3558', INK = '#a9a9bd';

const $ = (id) => document.getElementById(id);

function element(tag, className, text) {
    const el = document.createElement(tag);
    if (className) el.className = className;
    if (text !== undefined) el.textContent = text; // topic names come from the bag: never as HTML
    return el;
}

function formatValue(v) {
    if (v === undefined || Number.isNaN(v)) return '-';
    const size = Math.abs(v);
    return size !== 0 && (size < 1e-3 || size >= 1e6) ? v.toExponential(2) : String(+v.toFixed(4));
}

/** Round axis values between lo and hi, about `count` of them. */
function ticks(lo, hi, count) {
    const raw = (hi - lo) / count;
    const power = 10 ** Math.floor(Math.log10(raw));
    const step = [1, 2, 5, 10].find((s) => s * power >= raw) * power;
    const found = [];
    for (let i = Math.ceil(lo / step); i * step <= hi; i++) found.push(+(i * step).toPrecision(12));
    return found;
}

/** One plot: the fields of a topic that share a parent, e.g. angular_velocity's x, y and z. */
class Panel {
    constructor(topic, group, parent) {
        this.times = [];
        this.series = []; // {name, values, visible, color, dash, button, valueEl}
        this.byName = new Map();
        this.el = element('div', 'panel');
        this.el.append(element('h4', '', group || topic));
        this.canvas = this.el.appendChild(document.createElement('canvas'));
        this.canvas.setAttribute('role', 'img');
        this.canvas.setAttribute('aria-label', `${topic} ${group} over time; the current values are in the legend`);
        this.legend = this.el.appendChild(element('div', 'legend'));
        this.allButton = null;
        parent.append(this.el);
    }

    addSeries(name) {
        const i = this.series.length;
        const s = {
            name, values: new Array(this.times.length).fill(NaN), visible: i < COLORS.length,
            color: COLORS[i % COLORS.length],
            dash: DASHES[Math.floor(i / COLORS.length) % DASHES.length],
        };
        s.button = element('button');
        s.button.innerHTML = `<svg width="18" height="4" aria-hidden="true"><line x2="18" y1="2" y2="2" stroke="${s.color}" stroke-width="2" stroke-dasharray="${s.dash}"/></svg>`;
        s.valueEl = element('span', 'value');
        s.button.append(element('span', '', name), s.valueEl);
        s.button.onclick = () => this.show(s, !s.visible);
        this.legend.insertBefore(s.button, this.allButton);
        this.series.push(s);
        this.byName.set(name, s);
        this.show(s, s.visible);
        return s;
    }

    show(series, visible) {
        series.visible = visible;
        series.button.setAttribute('aria-pressed', visible);
        this.changed = true;
        if (this.series.length <= COLORS.length) return;
        if (!this.allButton) {
            this.allButton = this.legend.appendChild(element('button', 'all'));
            this.allButton.onclick = () => {
                const all = this.series.some((s) => !s.visible);
                this.series.forEach((s, i) => this.show(s, all || i < COLORS.length));
            };
        }
        const hidden = this.series.some((s) => !s.visible);
        this.allButton.textContent = hidden ? `Show all ${this.series.length}` : `Show the first ${COLORS.length}`;
    }

    add(time, fields) {
        this.times.push(time);
        if (this.times.length % 100 === 0) this.trim(time - 60); // the longest window, so choosing it has data
        for (const [name, value] of fields) {
            const s = this.byName.get(name) || this.addSeries(name);
            s.values.length = this.times.length - 1; // a field this topic doesn't always have
            s.values.push(value);
        }
        this.changed = true;
    }

    /** Forget what is older than `from`, now and then rather than at every message. */
    trim(from) {
        let old = 0;
        while (old < this.times.length && this.times[old] < from) old++;
        old = Math.max(old - 1, this.times.length - MAX_POINTS); // one more: the line comes in from the left edge
        if (old < 500 && old < this.times.length - 1) return;
        this.times.splice(0, old);
        for (const s of this.series) s.values.splice(0, old);
    }

    clear() {
        this.times = [];
        for (const s of this.series) s.values = [];
        this.changed = true;
    }

    /** Draw times `from` to `to`. `at` is the time under the pointer or null. */
    draw(from, to, at, events) {
        const ratio = window.devicePixelRatio || 1;
        const width = this.canvas.clientWidth, height = this.canvas.clientHeight;
        if (!width) return;
        if (this.canvas.width !== Math.round(width * ratio)) this.canvas.width = Math.round(width * ratio);
        if (this.canvas.height !== Math.round(height * ratio)) this.canvas.height = Math.round(height * ratio);
        const c = this.canvas.getContext('2d');
        c.setTransform(ratio, 0, 0, ratio, 0, 0);
        c.clearRect(0, 0, width, height);
        const left = Panel.LEFT, right = width - 8, top = 8, bottom = height - 20;

        const { times } = this;
        let first = times.findIndex((t) => t >= from);
        first = first < 0 ? times.length : Math.max(0, first - 1);
        let lo = Infinity, hi = -Infinity;
        for (const s of this.series) {
            if (!s.visible) continue;
            for (let i = first; i < s.values.length; i++) {
                if (s.values[i] < lo) lo = s.values[i];
                if (s.values[i] > hi) hi = s.values[i];
            }
        }
        if (lo > hi) [lo, hi] = [-1, 1];
        const pad = (hi - lo) * 0.06 || Math.abs(hi) * 0.1 || 1; // a constant gets room too
        lo -= pad;
        hi += pad;
        const x = (t) => left + (right - left) * (t - from) / (to - from);
        const y = (v) => bottom - (bottom - top) * (v - lo) / (hi - lo);

        c.font = '11px system-ui, sans-serif';
        c.fillStyle = INK;
        c.strokeStyle = GRID;
        c.lineWidth = 1;
        c.beginPath();
        c.textAlign = 'right';
        c.textBaseline = 'middle';
        for (const v of ticks(lo, hi, 4)) {
            c.moveTo(left, Math.round(y(v)) + 0.5);
            c.lineTo(right, Math.round(y(v)) + 0.5);
            c.fillText(formatValue(v), left - 6, y(v));
        }
        c.textAlign = 'center';
        c.textBaseline = 'top';
        for (const t of ticks(from, to, Math.max(2, width / 120))) {
            c.moveTo(Math.round(x(t)) + 0.5, top);
            c.lineTo(Math.round(x(t)) + 0.5, bottom);
            if (x(t) < right - 12) c.fillText(`${+t.toFixed(3)} s`, x(t), bottom + 5);
        }
        c.stroke();

        c.save();
        c.beginPath();
        c.rect(left, 0, right - left, bottom + 1);
        c.clip();
        c.lineWidth = 2;
        c.lineJoin = 'round';
        for (const s of this.series) {
            if (!s.visible) continue;
            c.strokeStyle = s.color;
            c.setLineDash(s.dash);
            c.beginPath();
            // With several points per pixel, their first, lowest, highest and
            // last draw the same line.
            let pixel = null, low = 0, high = 0, last = 0, down = false;
            const end = () => { if (pixel !== null) { c.lineTo(pixel, y(low)); c.lineTo(pixel, y(high)); c.lineTo(pixel, y(last)); } };
            for (let i = first; i < s.values.length; i++) {
                const v = s.values[i];
                if (!(v >= -Infinity)) { end(); pixel = null; down = false; continue; } // missing: a gap
                const px = Math.round(x(times[i]) * ratio) / ratio;
                if (px === pixel) {
                    if (v < low) low = v;
                    if (v > high) high = v;
                } else {
                    end();
                    if (down) c.lineTo(px, y(v)); else c.moveTo(px, y(v));
                    pixel = px;
                    low = high = v;
                }
                last = v;
                down = true;
            }
            end();
            c.stroke();
        }
        c.setLineDash([]);

        c.lineWidth = 1;
        c.fillStyle = c.strokeStyle = '#f5e3a6';
        c.textBaseline = 'top';
        for (const e of events) {
            if (e.time < from || e.time > to) continue;
            const ex = Math.round(x(e.time)) + 0.5, leftward = ex > (left + right) / 2;
            c.beginPath();
            c.moveTo(ex, 0);
            c.lineTo(ex, bottom);
            c.stroke();
            c.textAlign = leftward ? 'right' : 'left';
            c.fillText(e.text, ex + (leftward ? -5 : 5), 1);
        }
        if (at !== null) {
            c.strokeStyle = '#e0e0e0';
            c.beginPath();
            c.moveTo(Math.round(x(at)) + 0.5, top);
            c.lineTo(Math.round(x(at)) + 0.5, bottom);
            c.stroke();
        }
        c.restore();
    }

    /** Values in the legend: at time `at`, or the newest. */
    showValues(at) {
        let i = this.times.length - 1;
        if (at !== null) while (i > 0 && this.times[i] > at) i--;
        for (const s of this.series) {
            const text = formatValue(s.values[i]);
            if (s.valueEl.textContent !== text) s.valueEl.textContent = text;
        }
    }
}
Panel.LEFT = 62; // room for the y axis numbers

class ResurrectorViewer {
    constructor() {
        this.ws = null;
        this.topics = [];
        this.cards = new Map(); // ticked topic -> {el, noteEl, panels: Map(group -> Panel)}
        this.events = [];       // {time, topic, text}
        this.start = null;      // epoch seconds shown as 0
        this.latest = null;     // newest message time shown
        this.window = 10;
        this.hover = null;      // 0..1 across the plots, or null
        this.live = false;
        this.duration = 0;
        this.seeking = false;
        this.messages = 0;
        this.nextDraw = 0;
        this.nextValues = 0;

        $('play-btn').onclick = () => this.command('play');
        $('pause-btn').onclick = () => this.command('pause');
        const slider = $('seek-slider');
        slider.oninput = () => { this.seeking = true; this.showPosition(+slider.value); };
        slider.onchange = async () => {
            await this.command(`seek?t=${slider.value}`);
            this.seeking = false;
        };
        $('speed-select').onchange = (e) => this.command(`speed?v=${e.target.value}`);
        this.showSpeed(1);
        $('window-select').onchange = (e) => { this.window = +e.target.value; this.redraw = true; };
        const plots = $('plots-container');
        plots.addEventListener('pointermove', (e) => {
            const box = e.target instanceof HTMLCanvasElement ? e.target.getBoundingClientRect() : null;
            this.hover = box && (e.clientX - box.left - Panel.LEFT) / (box.width - Panel.LEFT - 8);
            if (this.hover < 0 || this.hover > 1) this.hover = null;
            this.redraw = true;
        });
        plots.addEventListener('pointerleave', () => { this.hover = null; this.redraw = true; });
        new ResizeObserver(() => { this.redraw = true; }).observe(plots);

        this.connect();
        this.poll();
        setInterval(() => {
            $('msg-rate').textContent = `${this.messages} msg/s`;
            this.messages = 0;
        }, 1000);
        const frame = () => { this.frame(); requestAnimationFrame(frame); };
        requestAnimationFrame(frame);
    }

    // --- Connection ---

    connect() {
        this.ws = new WebSocket(`${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}/ws`);
        this.ws.onopen = async () => {
            this.connected(true);
            this.sendTopics();
            try { // also after a reconnect: it may be another bag by now
                const meta = await (await fetch('/api/metadata')).json();
                this.live = meta.mode === 'live';
                this.duration = meta.duration_sec || 0;
                this.start = this.live ? null : meta.start_time_sec;
                this.clear();
                $('playback-controls').hidden = this.live;
                $('seek-slider').max = this.duration;
            } catch (e) { /* the connection's own close handler retries */ }
        };
        this.ws.onmessage = (event) => this.onMessage(JSON.parse(event.data));
        this.ws.onclose = () => {
            this.connected(false);
            setTimeout(() => this.connect(), 2000);
        };
    }

    connected(yes) {
        $('status-dot').classList.toggle('connected', yes);
        $('status-text').textContent = yes ? 'Connected' : 'Disconnected';
        for (const el of $('playback-controls').querySelectorAll('button, input, select')) el.disabled = !yes;
        if (!yes) $('state-text').textContent = 'The bridge doesn\'t answer. Start it again; this page reconnects by itself.';
    }

    /** Ask for the ticked topics only; without any, for none. */
    sendTopics() {
        if (this.ws.readyState !== WebSocket.OPEN) return;
        const topics = [...this.cards.keys()];
        this.ws.send(JSON.stringify(topics.length ? { type: 'subscribe', topics } : { type: 'unsubscribe' }));
    }

    onMessage(data) {
        if (data.type === undefined) this.onData(data);
        else if (data.type === 'topics') this.showTopics(data.available || []);
        else if (data.type === 'event') {
            this.events.push({ time: data.timestamp_ns / 1e9, topic: data.topic, text: data.text });
            this.events.splice(0, this.events.length - 200);
            this.redraw = true;
        } else if (data.type === 'dropped') {
            $('dropped').hidden = false;
            $('dropped').textContent = `This page can't keep up: ${data.total.toLocaleString('en-US')} messages left out so far, `
                + 'spread evenly. Untick topics, lower the speed, or start the bridge with --max-rate.';
        } else if (data.type === 'error') {
            this.notice(data.details.map((d) => [d.topic, d.reason].filter(Boolean).join(': ')).join('; '));
        }
    }

    onData(data) {
        this.messages++;
        const time = data.timestamp;
        let card, topic;
        const groups = new Map();
        for (const key in data) {
            if (key === 'timestamp') continue;
            if (card === undefined) {
                // One message has one topic: the longest ticked name its keys
                // start with ("/imu/data" before "/imu").
                topic = '';
                for (const name of this.cards.keys()) {
                    if (name.length > topic.length && key.startsWith(`${name}/`)) topic = name;
                }
                card = this.cards.get(topic);
                if (!card) return; // unticked a moment ago
            }
            const cut = key.lastIndexOf('/');
            const group = key.slice(topic.length + 1, Math.max(cut, topic.length + 1));
            if (!groups.has(group)) groups.set(group, []);
            const value = data[key];
            groups.get(group).push([key.slice(cut + 1), value === null ? NaN : Number(value)]);
        }
        if (!card) return;
        if (this.start === null) this.start = time;
        if (this.latest !== null && time < this.latest - 0.001) this.clear(); // back to an earlier point
        this.latest = time;
        for (const [group, fields] of groups) {
            let panel = card.panels.get(group);
            if (!panel) {
                panel = new Panel(topic, group.replace(/\/$/, ''), card.el);
                card.panels.set(group, panel);
                card.waiting.hidden = true;
            }
            panel.add(time - this.start, fields);
        }
    }

    // --- Topics ---

    showTopics(topics) {
        this.topics = topics;
        $('topic-list').replaceChildren(...topics.map((topic) => {
            const row = element('label', 'topic-item');
            const box = row.appendChild(element('input'));
            box.type = 'checkbox';
            box.checked = this.cards.has(topic.name);
            box.onchange = () => this.tick(topic, box.checked);
            const text = row.appendChild(element('div'));
            text.append(element('div', 'name', topic.name));
            text.append(element('div', 'type', topic.type + (topic.hz ? ` @ ${topic.hz} Hz` : '')));
            if (topic.note) text.append(element('div', 'note', topic.note));
            return row;
        }));
        for (const [name, card] of this.cards) {
            card.note.textContent = topics.find((t) => t.name === name)?.note || '';
            if (card.note.textContent) card.waiting.hidden = true; // it's about a message that came
        }
    }

    tick(topic, on) {
        if (on) {
            const el = element('div', 'card');
            const note = element('div', 'note muted', topic.note || '');
            const waiting = element('div', 'note muted', 'Nothing received yet.');
            el.append(element('h3', '', topic.name), note, waiting);
            $('plots-container').append(el);
            this.cards.set(topic.name, { el, note, waiting, panels: new Map() });
        } else {
            this.cards.get(topic.name)?.el.remove();
            this.cards.delete(topic.name);
        }
        $('empty-state').hidden = this.cards.size > 0;
        this.sendTopics();
    }

    panels() {
        return [...this.cards.values()].flatMap((card) => [...card.panels.values()]);
    }

    clear() {
        this.latest = null;
        for (const panel of this.panels()) panel.clear();
    }

    // --- Drawing ---

    frame() {
        const now = performance.now();
        if (now < this.nextDraw || this.start === null) return;
        const view = $('plots-container').getBoundingClientRect();
        const inView = (panel) => { // the others are drawn when scrolled to
            const box = panel.el.getBoundingClientRect();
            return box.bottom >= view.top && box.top <= view.bottom;
        };
        if (!this.redraw && !this.panels().some((p) => p.changed && inView(p))) return;
        const to = Math.max((this.latest ?? this.start) - this.start, this.window), from = to - this.window;
        const at = this.hover === null ? null : from + this.hover * this.window;
        const values = this.redraw || now >= this.nextValues;
        this.redraw = false;
        for (const [topic, card] of this.cards) {
            const events = this.events.filter((e) => !e.topic || e.topic === topic)
                .map((e) => ({ time: e.time - this.start, text: e.text }));
            for (const panel of card.panels.values()) {
                if (!inView(panel)) { panel.changed = true; continue; }
                panel.draw(from, to, at, events);
                if (values) panel.showValues(at);
                panel.changed = false;
            }
        }
        if (values) this.nextValues = now + 150; // numbers changing faster can't be read
        this.nextDraw = now + 4 * (performance.now() - now);
    }

    // --- Playback ---

    async command(what) {
        try {
            const reply = await (await fetch(`/api/playback/${what}`, { method: 'POST' })).json();
            this.notice(reply.error || reply.note || '');
        } catch (e) {
            this.notice('The bridge doesn\'t answer.');
        }
        await this.refresh();
    }

    async refresh() {
        const status = await (await fetch('/api/status')).json();
        if (status.error) this.notice(status.error);
        $('skipped').hidden = !status.skipped_by_max_rate;
        $('skipped').textContent = `--max-rate ${status.max_rate_hz} left out `
            + `${(status.skipped_by_max_rate || 0).toLocaleString('en-US')} messages so far, evenly spread.`;
        const failed = Object.entries(status.failed_to_decode || {});
        $('failed').hidden = !failed.length;
        const lines = failed.slice(0, 5).map(([topic, { messages: n, first_error: error }]) => `${topic}: ${n.toLocaleString('en-US')} `
            + `${n === 1 ? 'message' : 'messages'} so far failed to decode, so nothing is drawn there.${error ? ` The first error: ${error}` : ''}`);
        if (failed.length > 5) lines.push(`And ${failed.length - 5} more topics.`);
        $('failed').replaceChildren(...lines.map(text => Object.assign(document.createElement('div'), { textContent: text })));
        if (status.mode === 'live') {
            const waiting = status.waiting || [];
            $('state-text').textContent = waiting.length ? `Live. Nobody publishes ${waiting.join(', ')} yet.` : 'Live';
            return;
        }
        const { state, position_sec: position } = status;
        $('play-btn').classList.toggle('active', state === 'playing');
        $('pause-btn').classList.toggle('active', state === 'paused');
        this.showSpeed(status.speed);
        if (!this.seeking) {
            $('seek-slider').value = position;
            this.showPosition(position);
        }
        $('state-text').textContent = state === 'playing' ? (status.loop ? 'Playing, looping' : 'Playing')
            : state === 'paused' ? 'Paused'
            : status.progress >= 1 ? 'At the end. Play starts it again.'
            : position > 0 ? 'Stopped' : 'Waiting at the start. Press Play.';
    }

    async poll() {
        try { await this.refresh(); } catch (e) { /* said by the connection's close handler */ }
        setTimeout(() => this.poll(), 500);
    }

    showPosition(sec) {
        const digits = this.duration > 0 && this.duration < 1 ? 1 - Math.floor(Math.log10(this.duration)) : 1;
        $('time-display').textContent = `${sec.toFixed(digits)} s / ${this.duration.toFixed(digits)} s`;
    }

    showSpeed(speed) {
        const select = $('speed-select');
        if (![...select.options].some((o) => +o.value === speed)) { // e.g. --speed 3
            const speeds = [...new Set([...SPEEDS, speed])].sort((a, b) => a - b);
            select.replaceChildren(...speeds.map((s) => new Option(`${s}x`, s)));
        }
        if (+select.value !== speed) select.value = speed;
    }

    notice(text) {
        $('notice').textContent = text;
        $('notice').hidden = !text;
    }
}

const viewer = new ResurrectorViewer();
