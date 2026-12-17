# ProTalk Realtime STT — Интеграция потокового распознавания речи (`wss://live.pro-talk.ru/stt/ws`)

Практическое руководство (skill) по подключению потокового перевода речи в текст через WebSocket-сервис ProTalk для фронтенд-приложений на базе Node.js (Vite / React / Next.js / Vue / Vanilla TypeScript).

---

## 1. Архитектура и поток данных

```text
Микрофон (44.1 / 48 kHz Float32)
  │
  ├──▶ AnalyserNode ──────────────────────────▶ Живая волна (Canvas 60fps)
  │
  └──▶ AudioWorklet (ресемплинг → 16 kHz PCM16 LE, чанки 80 мс = 2560 байт)
         │
         ├──[до получения `ready`]──▶ Кольцевой буфер (до ~6 с) + Fallback PCM буфер
         │
         └──[после `ready`]─────────▶ wss://live.pro-talk.ru/stt/ws
                                         │
                                         ├── ◀── ready
                                         ├── ◀── partial (серый курсив, заменяемый хвост)
                                         ├── ◀── final   (фиксация в основной текст)
                                         ├── ◀── done    (финал после finalize + stop)
                                         └── ──▶ ping / finalize / stop
```

### Ключевые особенности реализации
1. **Нулевая потеря начала речи**: аудио с 0-й секунды буферизуется, пока устанавливается WS-соединение и приходит `ready`. Если WS не ответил за 5 с или закрылся до первого транскрипта — накопленный PCM16 кодируется в WAV и отправляется на резервный HTTP STT без потери первых слов.
2. **Быстрый старт**: если разрешение на микрофон уже выдано (`navigator.permissions.query({ name: 'microphone' })`), WebSocket открывается параллельно с `getUserMedia`.
3. **Мгновенная фиксация хвоста**: при нажатии «Стоп» или «Отправить» клиент сбрасывает остаток сэмплов из `AudioWorklet` (`flush`), отправляет `{"type":"finalize"}` и следом `{"type":"stop"}`, ожидая `done` до 800 мс.
4. **Многоуровневая дедупликация**: защищает текст от двойных `final` на паузах, повторов в серверном поле `full`, сдвига слов при уточнении начала фразы (`ё`/`е`, удаление междометий) и повторов старых фраз в длинной тишине.

---

## 2. Протокол `wss://live.pro-talk.ru/stt/ws`

### URL и query-параметры

```text
wss://live.pro-talk.ru/stt/ws?botId=<ID>&botToken=<TOKEN>&email=<EMAIL>&language=ru&sampleRate=16000&interim=1&endpointing=400
```

| Параметр | Обязательный | Значение по умолчанию | Описание |
|---|---|---|---|
| `botId` | Да | — | ID бота ProTalk (не демо-бот) |
| `botToken` | Да | — | Токен бота ProTalk (в логах обязательно маскировать) |
| `email` | Да | — | Email авторизованного пользователя |
| `language` | Нет | `ru` | Код языка (`ru`, `en` и др.) |
| `sampleRate` | Нет | `16000` | Частота дискретизации PCM16 моно (Гц) |
| `interim` | Нет | `1` | `1` — слать промежуточные `partial`, `0` — только `final` |
| `endpointing` | Нет | `400` | Длительность паузы (мс) для авто-фиксации фразы (`150–1500`) |

### Исходящие сообщения клиента
- **Бинарный фрейм (`ArrayBuffer`)**: PCM16 Little-Endian, моно, 16 000 Гц. Рекомендуемый размер чанка — **1280 сэмплов = 2560 байт (80 мс)**. Отправлять только после `ready` (или при неявном `ready` после первого `partial`/`final`), контролируя `ws.bufferedAmount < 256 * 1024`.
- **Keepalive** (раз в 25 секунд): `{"type":"ping"}`.
- **Принудительная фиксация текущей фразы**: `{"type":"finalize"}`.
- **Корректное завершение сессии**: `{"type":"finalize"}` → `{"type":"stop"}`.

### Входящие сообщения сервера (JSON)
| `type` | Поля | Назначение |
|---|---|---|
| `ready` | — | Сервер и upstream-провайдер готовы принимать бинарный PCM |
| `partial` / `transcript.partial` | `text` / `transcript`, `full?`, `is_final?` | Живой черновик текущей фразы. Если `transcript.partial` с `is_final: true` — трактовать как `final` |
| `final` / `transcript.final` | `text` / `transcript`, `full?`, `speechFinal?` | Зафиксированный сегмент речи |
| `done` | `text?`, `full?` | Завершение сессии после `stop` |
| `warning` | `message` | Нефатальное предупреждение |
| `error` | `message` / `error` | Ошибка авторизации или провайдера |
| `pong` | — | Ответ на `ping` |

---

## 3. Защита от дублирования текста на клиенте

В потоковых STT (xAI Grok / Deepgram и прокси над ними) при паузах и длинных диктовках встречаются типовые аномалии:
- двойная фиксация одной фразы (`is_final: true` + `transcript.final` / повторный `final` на паузе);
- раздувание серверного поля `full` при повторном добавлении сегмента;
- повтор старых фраз из начала диктовки во время длинной тишины;
- мелкие правки начала накопленного текста (`«А, привет»` → `«Привет»`, `«ещё»` → `«еще»`), которые ломают наивное сравнение `full.startsWith(confirmed)`.

### Правила безопасного склеивания
1. **Токенизация с нормализацией `ё → е`**: сравнивать слова без учёта регистра, пунктуации и различий `ё`/`е`.
2. **Приоритет `text` над `full`**: в `partial` и `final` сначала опираться на сегмент `text`. Серверный `full` принимать только если его последовательность токенов совпадает с очищенным результатом (например, для улучшения пунктуации), но никогда не принимать раздутый `full`.
3. **Edit-tolerant LCS-выравнивание префикса**: если `incoming` является кумулятивным текстом (начинается с `confirmed`), выравнивать через LCS, чтобы пропуск/вставка 1–2 слов в начале не приводила к повторному приклеиванию всей диктовки.
4. **Безусловная защита хвоста (`endsWithTokens`)**: как только фраза зафиксирована (стала белой), её повторный приход в конце `confirmed` — независимо от длины паузы — не дописывается повторно, а лишь заменяет хвост на вариант с лучшей пунктуацией.
5. **Отсечение повторов при тишине и повторов ранних фраз**:
   - Вычислять RMS-энергию каждого PCM16-чанка (порог речи `>= 0.018`).
   - Если микрофон молчит > 2.2 с (`isDuringSilence`), отбрасывать любые фрагменты из 2+ слов, уже встречавшиеся в `confirmed`.
   - Фразы из 4+ слов, дословно/почти дословно уже содержащиеся в `confirmed`, также отбрасывать.
6. **Осторожная обработка `done`**: если незафиксированного `partial` нет, `done` может только обновить пунктуацию при полном совпадении токенов, но не перезаписать чистый текст задублированным буфером.

---

## 4. Готовый пример для фронтенд-приложения (Node.js / Vite / TypeScript)

Ниже — минимальный самодостаточный клиент, который можно скопировать в любой проект на React / Vue / Next.js / Vite (`src/lib/protalkSttClient.ts`).

### 4.1. Клиентский модуль `protalkSttClient.ts`

```ts
export interface ProtalkSttOptions {
  wsUrl?: string; // по умолчанию wss://live.pro-talk.ru/stt/ws
  botId: string;
  botToken: string;
  email: string;
  language?: string; // 'ru' | 'en'
  interim?: boolean; // true
  endpointing?: number; // 400 ms
  onPartial: (partialText: string) => void;
  onConfirmedChange: (confirmedText: string) => void;
  onAudioLevel?: (level0to1: number) => void;
  onError?: (message: string) => void;
}

const TARGET_SAMPLE_RATE = 16000;
const CHUNK_SAMPLES = 1280; // 80ms @ 16kHz mono PCM16 LE = 2560 bytes

const PCM_WORKLET_CODE = `
class RealtimePCMProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.ratio = sampleRate / ${TARGET_SAMPLE_RATE};
    this.chunkSize = ${CHUNK_SAMPLES};
    this.out = new Int16Array(this.chunkSize);
    this.idx = 0;
    this.sum = 0;
    this.cnt = 0;
    this.phase = 0;

    this.port.onmessage = (e) => {
      if (e.data === 'flush') {
        if (this.cnt > 0 && this.idx < this.chunkSize) {
          const v = Math.max(-1, Math.min(1, this.sum / this.cnt));
          this.out[this.idx++] = v < 0 ? v * 0x8000 : v * 0x7fff;
          this.sum = 0;
          this.cnt = 0;
        }
        if (this.idx > 0) {
          const tail = this.out.slice(0, this.idx);
          this.port.postMessage(tail.buffer, [tail.buffer]);
          this.idx = 0;
        }
        this.port.postMessage('flushed');
      }
    };
  }

  push(s) {
    const v = s < -1 ? -1 : s > 1 ? 1 : s;
    this.out[this.idx++] = v < 0 ? v * 0x8000 : v * 0x7fff;
    if (this.idx >= this.chunkSize) {
      const payload = this.out;
      this.port.postMessage(payload.buffer, [payload.buffer]);
      this.out = new Int16Array(this.chunkSize);
      this.idx = 0;
    }
  }

  process(inputs) {
    const ch = inputs[0]?.[0];
    if (!ch) return true;
    if (Math.abs(this.ratio - 1) < 0.001) {
      for (let i = 0; i < ch.length; i++) this.push(ch[i]);
    } else {
      for (let i = 0; i < ch.length; i++) {
        this.sum += ch[i];
        this.cnt += 1;
        this.phase += 1;
        if (this.phase >= this.ratio) {
          this.push(this.sum / this.cnt);
          this.sum = 0;
          this.cnt = 0;
          this.phase -= this.ratio;
        }
      }
    }
    return true;
  }
}
registerProcessor('realtime-pcm-processor', RealtimePCMProcessor);
`;

interface WordToken {
  word: string;
  start: number;
  end: number;
}

const tokenize = (text: string): WordToken[] => {
  const out: WordToken[] = [];
  const re = /[\p{L}\p{N}]+/gu;
  let m: RegExpExecArray | null;
  while ((m = re.exec(text)) !== null) {
    out.push({
      word: m[0].toLowerCase().replace(/ё/g, 'е'),
      start: m.index,
      end: m.index + m[0].length
    });
  }
  return out;
};

const wordsMatch = (a: string, b: string): boolean => {
  if (a === b) return true;
  if (a.length >= 3 && b.length >= 3) {
    if (a.startsWith(b) || b.startsWith(a)) return true;
    const minLen = Math.min(a.length, b.length);
    if (minLen >= 4 && a.slice(0, minLen - 1) === b.slice(0, minLen - 1)) return true;
  }
  return false;
};

const seqMatch = (a: WordToken[], b: WordToken[]): boolean => {
  if (!a.length || a.length !== b.length) return false;
  let ok = 0;
  for (let i = 0; i < a.length; i++) if (wordsMatch(a[i].word, b[i].word)) ok++;
  return a.length <= 2 ? ok === a.length : ok / a.length >= 0.75;
};

const endsWithTokens = (base: WordToken[], suffix: WordToken[]): boolean =>
  suffix.length > 0 && base.length >= suffix.length && seqMatch(base.slice(-suffix.length), suffix);

const isContained = (confirmed: WordToken[], candidate: WordToken[]): boolean => {
  const m = confirmed.length;
  const n = candidate.length;
  if (!n || m < n) return false;
  const threshold = n <= 3 ? 1 : 0.8;
  for (let s = 0; s <= m - n; s++) {
    let ok = 0;
    for (let k = 0; k < n; k++) if (wordsMatch(confirmed[s + k].word, candidate[k].word)) ok++;
    if (ok / n >= threshold) return true;
  }
  return false;
};

const findAlignedPrefixEnd = (cTokens: WordToken[], iTokens: WordToken[]): number => {
  const m = cTokens.length;
  const n = iTokens.length;
  if (!m || !n || n < Math.ceil(m * 0.75)) return -1;

  if (n >= m) {
    let direct = 0;
    for (let i = 0; i < m; i++) if (wordsMatch(cTokens[i].word, iTokens[i].word)) direct++;
    if (direct / m >= (m <= 2 ? 1 : 0.75)) return m;
  }
  if (m <= 2) return -1;

  const slack = Math.min(12, Math.max(4, Math.ceil(m * 0.25)));
  const inLen = Math.min(n, m + slack);
  const cols = inLen + 1;
  const dp = new Uint16Array((m + 1) * cols);

  for (let i = 1; i <= m; i++) {
    for (let j = 1; j <= inLen; j++) {
      dp[i * cols + j] = wordsMatch(cTokens[i - 1].word, iTokens[j - 1].word)
        ? dp[(i - 1) * cols + (j - 1)] + 1
        : Math.max(dp[(i - 1) * cols + j], dp[i * cols + (j - 1)]);
    }
  }

  const best = dp[m * cols + inLen];
  if (best / m < 0.75) return -1;
  for (let j = 1; j <= inLen; j++) {
    if (dp[m * cols + j] === best) return j;
  }
  return inLen;
};

const appendText = (base: string, chunk: string): string => {
  const t = chunk.trim();
  if (!t) return base;
  if (!base) return t;
  return /\s$/.test(base) ? `${base}${t}` : `${base} ${t}`;
};

const computeRms = (buffer: ArrayBuffer): number => {
  const s = new Int16Array(buffer);
  if (!s.length) return 0;
  let sumSq = 0;
  for (let i = 0; i < s.length; i++) {
    const v = s[i] / 32768;
    sumSq += v * v;
  }
  return Math.sqrt(sumSq / s.length);
};

export class ProtalkRealtimeSttClient {
  private opts: ProtalkSttOptions;
  private ws: WebSocket | null = null;
  private stream: MediaStream | null = null;
  private audioCtx: AudioContext | null = null;
  private worklet: AudioWorkletNode | null = null;
  private pingTimer: ReturnType<typeof setInterval> | null = null;
  private workletUrl: string | null = null;

  private isReady = false;
  private pendingPcm: ArrayBuffer[] = [];
  private confirmed = '';
  private partial = '';
  private lastSpeechAt = 0;
  private hadSpeechSinceFinal = false;
  private stopResolve: (() => void) | null = null;
  private flushResolve: (() => void) | null = null;

  constructor(opts: ProtalkSttOptions) {
    this.opts = opts;
  }

  async start(): Promise<void> {
    this.confirmed = '';
    this.partial = '';
    this.isReady = false;
    this.pendingPcm = [];
    this.lastSpeechAt = 0;
    this.hadSpeechSinceFinal = false;

    this.stream = await navigator.mediaDevices.getUserMedia({
      audio: {
        channelCount: { ideal: 1 },
        sampleRate: { ideal: TARGET_SAMPLE_RATE },
        echoCancellation: true,
        noiseSuppression: true,
        autoGainControl: true
      }
    });

    const params = new URLSearchParams({
      botId: this.opts.botId,
      botToken: this.opts.botToken,
      email: this.opts.email,
      language: this.opts.language ?? 'ru',
      sampleRate: String(TARGET_SAMPLE_RATE),
      interim: (this.opts.interim ?? true) ? '1' : '0',
      endpointing: String(this.opts.endpointing ?? 400)
    });

    const wsBase = this.opts.wsUrl ?? 'wss://live.pro-talk.ru/stt/ws';
    const ws = new WebSocket(`${wsBase}?${params.toString()}`);
    ws.binaryType = 'arraybuffer';
    this.ws = ws;

    ws.onmessage = (ev) => this.handleMessage(ev);
    ws.onerror = () => this.opts.onError?.('WebSocket STT connection error');
    ws.onclose = () => {
      if (this.stopResolve) {
        this.stopResolve();
        this.stopResolve = null;
      }
    };

    const ctx = new AudioContext({ sampleRate: TARGET_SAMPLE_RATE });
    this.audioCtx = ctx;
    if (ctx.state === 'suspended') await ctx.resume();

    if (!this.workletUrl) {
      this.workletUrl = URL.createObjectURL(
        new Blob([PCM_WORKLET_CODE], { type: 'application/javascript' })
      );
    }
    await ctx.audioWorklet.addModule(this.workletUrl);

    const source = ctx.createMediaStreamSource(this.stream);
    const worklet = new AudioWorkletNode(ctx, 'realtime-pcm-processor');
    const silentGain = ctx.createGain();
    silentGain.gain.value = 0;

    worklet.port.onmessage = (e: MessageEvent<ArrayBuffer | string>) => {
      if (e.data === 'flushed') {
        this.flushResolve?.();
        this.flushResolve = null;
        return;
      }
      if (e.data instanceof ArrayBuffer) {
        this.handlePcmChunk(e.data);
      }
    };

    source.connect(worklet);
    worklet.connect(silentGain);
    silentGain.connect(ctx.destination);
    this.worklet = worklet;
  }

  /** Принудительно фиксирует текущую незавершённую фразу без остановки записи */
  finalize(): void {
    if (this.ws?.readyState === WebSocket.OPEN && this.isReady) {
      this.ws.send(JSON.stringify({ type: 'finalize' }));
    }
  }

  /** Сбрасывает остаток аудио, отправляет finalize + stop и ждёт done (до stopWaitMs) */
  async stop(stopWaitMs = 800): Promise<string> {
    if (this.worklet) {
      await new Promise<void>((resolve) => {
        const t = setTimeout(resolve, 40);
        this.flushResolve = () => {
          clearTimeout(t);
          resolve();
        };
        this.worklet?.port.postMessage('flush');
      });
    }

    this.releaseMic();

    if (this.ws?.readyState === WebSocket.OPEN && this.isReady && stopWaitMs > 0) {
      await new Promise<void>((resolve) => {
        const timer = setTimeout(() => {
          this.stopResolve = null;
          resolve();
        }, stopWaitMs);
        this.stopResolve = () => {
          clearTimeout(timer);
          resolve();
        };
        this.ws?.send(JSON.stringify({ type: 'finalize' }));
        this.ws?.send(JSON.stringify({ type: 'stop' }));
      });
    }

    // Если сервер не успел прислать done — сохраняем незафиксированный хвост
    if (this.partial) {
      this.confirmed = appendText(this.confirmed, this.partial);
      this.partial = '';
      this.opts.onPartial('');
      this.opts.onConfirmedChange(this.confirmed);
    }

    this.cleanupWs();
    return this.confirmed;
  }

  private handlePcmChunk(buffer: ArrayBuffer): void {
    const rms = computeRms(buffer);
    if (rms >= 0.018) {
      this.lastSpeechAt = performance.now();
      this.hadSpeechSinceFinal = true;
    }
    this.opts.onAudioLevel?.(rms < 0.015 ? 0 : Math.min(1, Math.pow((rms - 0.015) * 4.8, 0.8)));

    const ws = this.ws;
    if (!ws) return;
    if (ws.readyState === WebSocket.OPEN && this.isReady) {
      if (ws.bufferedAmount < 256 * 1024) ws.send(buffer);
    } else if (ws.readyState === WebSocket.CONNECTING || !this.isReady) {
      if (this.pendingPcm.length >= 80) this.pendingPcm.shift();
      this.pendingPcm.push(buffer);
    }
  }

  private markReady(): void {
    if (this.isReady || !this.ws) return;
    this.isReady = true;
    for (const chunk of this.pendingPcm) {
      if (this.ws.readyState === WebSocket.OPEN) this.ws.send(chunk);
    }
    this.pendingPcm = [];
    this.pingTimer = setInterval(() => {
      if (this.ws?.readyState === WebSocket.OPEN) {
        this.ws.send(JSON.stringify({ type: 'ping' }));
      }
    }, 25_000);
  }

  private handleMessage(event: MessageEvent): void {
    if (typeof event.data !== 'string') return;
    let msg: any;
    try {
      msg = JSON.parse(event.data);
    } catch {
      return;
    }

    const rawType = typeof msg?.type === 'string' ? msg.type : '';
    const type =
      rawType === 'transcript.partial'
        ? msg.is_final
          ? 'final'
          : 'partial'
        : rawType === 'transcript.final'
          ? 'final'
          : rawType;

    if (type === 'ready') {
      this.markReady();
      return;
    }

    const incomingText = String(msg.text ?? msg.transcript ?? '').trim();
    const isSilence =
      !this.hadSpeechSinceFinal &&
      this.lastSpeechAt > 0 &&
      performance.now() - this.lastSpeechAt > 2200;

    if (type === 'partial') {
      this.markReady();
      this.partial = this.extractPartial(incomingText, isSilence);
      this.opts.onPartial(this.partial);
      return;
    }

    if (type === 'final') {
      this.markReady();
      const next = this.mergeFinal(incomingText, isSilence);
      const changed = next !== this.confirmed;
      this.confirmed = next;
      this.partial = '';
      if (changed) this.hadSpeechSinceFinal = false;
      this.opts.onPartial('');
      this.opts.onConfirmedChange(this.confirmed);
      return;
    }

    if (type === 'done') {
      if (this.partial) {
        this.confirmed = this.mergeFinal(incomingText || this.partial, false);
        this.partial = '';
        this.opts.onPartial('');
        this.opts.onConfirmedChange(this.confirmed);
      }
      this.stopResolve?.();
      this.stopResolve = null;
      return;
    }

    if (type === 'error') {
      this.opts.onError?.(msg.message || msg.error || 'STT error');
    }
  }

  private extractPartial(raw: string, isSilence: boolean): string {
    if (!raw) return '';
    if (!this.confirmed) return raw;
    const cTokens = tokenize(this.confirmed);
    const tTokens = tokenize(raw);
    if (!tTokens.length) return '';

    const alignedEnd = findAlignedPrefixEnd(cTokens, tTokens);
    if (alignedEnd !== -1) {
      return alignedEnd >= tTokens.length ? '' : raw.slice(tTokens[alignedEnd].start).trim();
    }
    if (endsWithTokens(cTokens, tTokens)) return '';
    if ((tTokens.length >= 4 || (isSilence && tTokens.length >= 2)) && isContained(cTokens, tTokens)) {
      return '';
    }
    return raw;
  }

  private mergeFinal(chunk: string, isSilence: boolean): string {
    if (!chunk) return this.confirmed;
    if (!this.confirmed) return chunk;

    const cTokens = tokenize(this.confirmed);
    const iTokens = tokenize(chunk);
    if (!iTokens.length) return this.confirmed;

    // 1. Кумулятивное продолжение с допуском на вставку/удаление слов
    const alignedEnd = findAlignedPrefixEnd(cTokens, iTokens);
    if (alignedEnd !== -1) {
      if (alignedEnd >= iTokens.length) return this.confirmed;
      const tail = chunk.slice(iTokens[alignedEnd].start).trim();
      const tailTokens = tokenize(tail);
      if (endsWithTokens(cTokens, tailTokens)) return this.confirmed;
      return appendText(this.confirmed, tail);
    }

    // 2. Безусловная защита последней зафиксированной фразы (не дублировать на повторных паузах)
    if (endsWithTokens(cTokens, iTokens)) {
      const cut = cTokens[cTokens.length - iTokens.length].start;
      const prefix = this.confirmed.slice(0, cut).trimEnd();
      return prefix ? appendText(prefix, chunk) : chunk;
    }

    // 3. Повтор ранних фраз (4+ слова) или любых фрагментов в тишине (2+ слова)
    if ((iTokens.length >= 4 || (isSilence && iTokens.length >= 2)) && isContained(cTokens, iTokens)) {
      return this.confirmed;
    }

    return appendText(this.confirmed, chunk);
  }

  private releaseMic(): void {
    this.worklet?.disconnect();
    this.worklet = null;
    if (this.audioCtx) {
      void this.audioCtx.close();
      this.audioCtx = null;
    }
    this.stream?.getTracks().forEach((t) => t.stop());
    this.stream = null;
  }

  private cleanupWs(): void {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
    if (this.ws) {
      this.ws.onopen = null;
      this.ws.onmessage = null;
      this.ws.onerror = null;
      this.ws.onclose = null;
      if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
        this.ws.close();
      }
      this.ws = null;
    }
  }
}
```

### 4.2. Пример подключения в React-компоненте (Vite / Next.js)

```tsx
import { useRef, useState } from 'react';
import { ProtalkRealtimeSttClient } from './lib/protalkSttClient';

export function VoiceInput({ botId, botToken, email }: { botId: string; botToken: string; email: string }) {
  const [text, setText] = useState('');
  const [partial, setPartial] = useState('');
  const [recording, setRecording] = useState(false);

  const clientRef = useRef<ProtalkRealtimeSttClient | null>(null);
  const baseTextRef = useRef('');

  const toggleRecording = async () => {
    if (recording) {
      await clientRef.current?.stop(800);
      clientRef.current = null;
      setRecording(false);
      return;
    }

    baseTextRef.current = text;
    const client = new ProtalkRealtimeSttClient({
      botId,
      botToken,
      email,
      language: 'ru',
      interim: true,
      endpointing: 400,
      onPartial: setPartial,
      onConfirmedChange: (sessionText) => {
        const base = baseTextRef.current;
        setText(base ? `${base.trimEnd()} ${sessionText}` : sessionText);
      },
      onError: (err) => console.error('[STT]', err)
    });

    clientRef.current = client;
    setRecording(true);
    await client.start();
  };

  return (
    <div>
      {recording ? (
        <div className="min-h-[52px] whitespace-pre-wrap">
          <span className="text-neutral-100">{text}</span>
          {partial && (
            <span className="italic text-neutral-400">
              {text ? ' ' : ''}
              {partial}
            </span>
          )}
        </div>
      ) : (
        <textarea value={text} onChange={(e) => setText(e.target.value)} rows={2} />
      )}

      <button type="button" onClick={toggleRecording}>
        {recording ? 'Стоп' : 'Микрофон'}
      </button>
    </div>
  );
}
```

---

## 5. Безопасный резервный режим (WAV Fallback)

Если `wss://live.pro-talk.ru/stt/ws` не прислал `ready` за 5 секунд или разорвал соединение до первого транскрипта:
1. Не пересоздавать `MediaStream` — продолжать копить чанки PCM16 16 кГц из того же `AudioWorklet` (с 0-й секунды!).
2. При нажатии «Стоп» собрать стандартный 44-байтный RIFF/WAVE заголовок + все накопленные PCM16 чанки в `Blob({ type: 'audio/wav' })`.
3. Отправить WAV на `POST https://file.pro-talk.ru/upload_tmp` (`FormData` с полем `file`), затем вызвать `GET https://api.pro-talk.ru/api/v1.0/stt_from_widget?url=<encodedUrl>` и забрать `data.text`.

---

## 6. Чеклист для продакшена

- **Никогда не рендерить серый `partial` внутри `<textarea>`**: на время диктовки заменять `<textarea>` визуально идентичным `<div>` с двумя `<span>` (подтверждённый текст + серый курсив `partial`), а после остановки возвращать `<textarea>` с фокусом в конце.
- **Снимать снимок черновика один раз (`baseTextRef`)** при старте сессии, чтобы каждое обновление `confirmed` пересобирало строку как `base + sessionText`, а не дописывало поверх уже обновлённого `text`.
- **Учитывать реальную частоту `AudioContext`**: Safari/macOS часто игнорируют `new AudioContext({ sampleRate: 16000 })` и создают 48 kHz — встроенный даунсемплинг в `AudioWorklet` обязателен.
- **Хранить `botToken` безопасно**: маскировать токен в логах/диагностике (`abc1...xyz9`). Если фронт не должен видеть `botToken`, проксировать WebSocket через собственный Node.js/Express-сервер, подставляя креды на бэкенде.
- **Добавлять `preconnect` в `index.html`**:
  ```html
  <link rel="preconnect" href="https://live.pro-talk.ru" crossorigin>
  <link rel="dns-prefetch" href="https://live.pro-talk.ru">
  ```
