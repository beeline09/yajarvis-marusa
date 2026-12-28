//! Realtime-разговор с Марусей для ядра Джарвиса.
//!
//! Ядро шлёт `realtime.open/feed/say/close`, микрофон приходит кусками по 20 мс. Каждая реплика
//! человека — отдельный gRPC-поток `Phrase/Speech`: куски WAV по 80 мс, конец реплики определяет
//! сервер (сам шлёт eos и finish). Затем забираем итог (распознанный текст, ответ, озвучка),
//! отдаём ядру события `user`, `bot`, `audio` и открываем следующий поток. Звук, пришедший между
//! репликами (человек заговорил поверх ответа), копится и уходит в новый поток.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jarvis_plugin_sdk::{Value, json, process::HostLink};
use tokio::sync::mpsc;

use crate::cloud::{Cloud, b64, out_rate, pb};

/// 80 мс × 16 кГц × 2 байта — размер куска, который просит сервер (chunk_length_hint).
const CHUNK: usize = 2560;
/// Сколько звука держим, пока поток закрыт (обрабатывается предыдущая реплика): до 4,8 с,
/// чтобы начало следующей фразы, сказанной поверх ответа, доехало целиком.
const CARRY_MAX: usize = CHUNK * 60;
/// Порог речи на кадр 20 мс (RMS, LSB) и порог тишины для взвода детектора.
const VAD_LOUD: f32 = 110.0;
const VAD_QUIET: f32 = 60.0;

struct Session {
    id: String,
    host: HostLink,
    cloud: Arc<Cloud>,
    /// Открытый поток: куда слать куски и счётчик кусков. None — реплика обрабатывается.
    tx: Mutex<Option<(mpsc::Sender<pb::SpeechRequest>, Arc<AtomicU32>)>>,
    carry: Mutex<Vec<u8>>,
    vad_carry: Mutex<Vec<u8>>,
    cancelled: AtomicBool,
    turns: AtomicU32,
    loud: AtomicU32,
    quiet: AtomicU32,
    armed: AtomicBool,
}

impl Session {
    fn event(&self, kind: &str, value: Value, last: bool) {
        let kind = kind.to_owned();
        let host = self.host.clone();
        let id = self.id.clone();
        tokio::spawn(async move {
            if let Err(e) = host.realtime_event(&id, &kind, value, last).await {
                eprintln!("marusa: событие {kind}: {e}");
            }
        });
    }

    /// Кадр 20 мс: детектор начала речи (перебивание) и отправка в поток.
    fn feed(&self, pcm: &[u8]) {
        if self.cancelled.load(Ordering::Relaxed) {
            return;
        }
        {
            let mut vad = self.vad_carry.lock().unwrap_or_else(|e| e.into_inner());
            vad.extend_from_slice(pcm);
            while vad.len() >= 640 {
                let frame: Vec<u8> = vad.drain(..640).collect();
                let rms = frame.chunks_exact(2).map(|c| i16::from_le_bytes([c[0], c[1]]) as f32).map(|v| v * v).sum::<f32>().sqrt() / 320.0;
                if rms >= VAD_LOUD {
                    self.loud.fetch_add(1, Ordering::Relaxed);
                    self.quiet.store(0, Ordering::Relaxed);
                } else if rms < VAD_QUIET {
                    self.quiet.fetch_add(1, Ordering::Relaxed);
                    self.loud.store(0, Ordering::Relaxed);
                }
                if self.loud.load(Ordering::Relaxed) >= 3 {
                    self.loud.store(0, Ordering::Relaxed);
                    if self.armed.swap(false, Ordering::Relaxed) {
                        self.event("speech_started", Value::Null, false);
                    }
                } else if self.quiet.load(Ordering::Relaxed) >= 25 {
                    self.armed.store(true, Ordering::Relaxed);
                }
            }
        }
        let mut carry = self.carry.lock().unwrap_or_else(|e| e.into_inner());
        carry.extend_from_slice(pcm);
        let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((tx, counter)) = guard.as_ref() {
            while carry.len() >= CHUNK {
                let chunk: Vec<u8> = carry.drain(..CHUNK).collect();
                if tx.try_send(Cloud::wav_chunk(&chunk, counter.fetch_add(1, Ordering::Relaxed) as i32)).is_err() {
                    break;
                }
            }
        } else if carry.len() > CARRY_MAX {
            let excess = carry.len() - CARRY_MAX;
            carry.drain(..excess);
        }
        drop(guard);
    }

    /// Один gRPC-поток = одна реплика. Возвращает Some(phrase_id), когда сервер дал итог.
    async fn utterance(&self, activation: &str) -> Option<String> {
        let (mut responses, tx) = match self.cloud.speech(activation).await {
            Ok(x) => x,
            Err(e) => {
                eprintln!("marusa: не открыть поток речи: {e}");
                self.event("error", json!(format!("Маруся недоступна: {e}")), true);
                tokio::time::sleep(Duration::from_secs(1)).await;
                return None;
            }
        };
        let counter = Arc::new(AtomicU32::new(0));
        {
            let mut carry = self.carry.lock().unwrap_or_else(|e| e.into_inner());
            let mut n = 0;
            while carry.len() >= CHUNK && n < 60 {
                let chunk: Vec<u8> = carry.drain(..CHUNK).collect();
                if tx.try_send(Cloud::wav_chunk(&chunk, counter.fetch_add(1, Ordering::Relaxed) as i32)).is_err() {
                    break;
                }
                n += 1;
            }
            *self.tx.lock().unwrap_or_else(|e| e.into_inner()) = Some((tx.clone(), counter.clone()));
        }
        let mut phrase_id = None;
        let mut done = false;
        while !done {
            tokio::select! {
                msg = responses.message() => match msg {
                    Ok(Some(resp)) => match resp.kind {
                        Some(pb::speech_response::Kind::Init(i)) => phrase_id = Some(i.phrase_id),
                        Some(pb::speech_response::Kind::TextSoFar(t)) if !t.text.is_empty() => {
                            self.event("user", json!(t.text), false);
                        }
                        Some(pb::speech_response::Kind::Finish(f)) => {
                            match f.continuation {
                                Some(pb::speech_response_finish::Continuation::Abort(a)) => {
                                    eprintln!("marusa: реплика прервана: {}", a.reason);
                                    phrase_id = None;
                                }
                                Some(pb::speech_response_finish::Continuation::Result(_)) => {}
                                _ => phrase_id = None,
                            }
                            done = true;
                        }
                        _ => {}
                    },
                    Ok(None) => done = true,
                    Err(e) => {
                        eprintln!("marusa: поток речи: {e}");
                        done = true;
                    }
                },
                _ = tokio::time::sleep(Duration::from_millis(150)) => {
                    if self.cancelled.load(Ordering::Relaxed) {
                        done = true;
                    }
                }
            }
        }
        // Дочитываем поток до закрытия сервером: если бросить RPC сразу после finish,
        // сервер считает клиента отвалившимся и результат фразы так и не готовится.
        drop(self.tx.lock().unwrap_or_else(|e| e.into_inner()).take());
        loop {
            match tokio::time::timeout(Duration::from_secs(3), responses.message()).await {
                Ok(Ok(Some(_))) => continue,
                _ => break,
            }
        }
        phrase_id
    }

    /// Итог реплики ядру: расшифровка, текст ответа и озвучка (кусками по секунде, с опережением).
    async fn deliver(&self, phrase_id: &str) {
        self.event("working", json!(1), false);
        let r = match self.cloud.phrase_result(phrase_id, Duration::from_secs(45)).await {
            Ok(r) => r,
            Err(e) => {
                eprintln!("marusa: {e}");
                self.event("working", json!(-1), false);
                return;
            }
        };
        self.event("working", json!(-1), false);
        // Пустой итог (сервер закрыл фразу без речи) ядру не пересылаем — пустая расшифровка
        // сбивает журнал разговора.
        if r.asr_text.trim().is_empty() && r.answer.trim().is_empty() && r.tts.is_empty() {
            return;
        }
        self.event("user", json!(r.asr_text.clone()), true);
        eprintln!("marusa: услышано: {}", r.asr_text);
        let spoken = r.tts.iter().find(|(t, _)| !t.is_empty()).map(|(t, _)| plain(t));
        let shown = if r.answer.is_empty() { spoken.clone().unwrap_or_default() } else { r.answer.clone() };
        if !shown.is_empty() {
            self.event("bot", json!(shown), false);
        }
        for (_, stream_id) in &r.tts {
            match self.cloud.tts(stream_id).await {
                Ok(pcm) => self.send_audio(&pcm).await,
                Err(e) => eprintln!("marusa: озвучка {stream_id}: {e}"),
            }
        }
    }

    async fn send_audio(&self, pcm: &[i16]) {
        const SEC: usize = out_rate();
        for (i, part) in pcm.chunks(SEC).enumerate() {
            if self.cancelled.load(Ordering::Relaxed) {
                return;
            }
            let bytes: Vec<u8> = part.iter().flat_map(|v| v.to_le_bytes()).collect();
            let host = self.host.clone();
            let id = self.id.clone();
            if let Err(e) = host.realtime_event(&id, "audio", json!(b64(&bytes)), false).await {
                eprintln!("marusa: audio: {e}");
                return;
            }
            if i + 1 < pcm.len().div_ceil(SEC) {
                tokio::time::sleep(Duration::from_millis(600)).await;
            }
        }
    }
}

/// Текст ответа без SSML-разметки (в `tts` приходит <speak …>…</speak>).
pub fn plain(text: &str) -> String {
    let mut out = String::new();
    let mut inside = false;
    for ch in text.chars() {
        match ch {
            '<' => inside = true,
            '>' => inside = false,
            _ if !inside => out.push(ch),
            _ => {}
        }
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub struct Realtime {
    cloud: Arc<Cloud>,
    sessions: Mutex<HashMap<String, Arc<Session>>>,
}

impl Realtime {
    pub fn new(cloud: Arc<Cloud>) -> Self {
        Self { cloud, sessions: Mutex::new(HashMap::new()) }
    }

    pub async fn open(&self, host: HostLink, id: &str) -> Result<Value, String> {
        if id.is_empty() {
            return Err("нет id разговора".into());
        }
        self.cloud.ensure_account().await?;
        let s = Arc::new(Session {
            id: id.to_owned(),
            host,
            cloud: self.cloud.clone(),
            tx: Mutex::new(None),
            carry: Mutex::new(Vec::new()),
            vad_carry: Mutex::new(Vec::new()),
            cancelled: AtomicBool::new(false),
            turns: AtomicU32::new(0),
            loud: AtomicU32::new(0),
            quiet: AtomicU32::new(50),
            armed: AtomicBool::new(true),
        });
        self.sessions.lock().unwrap_or_else(|e| e.into_inner()).insert(id.to_owned(), s.clone());
        tokio::spawn(async move {
            loop {
                if s.cancelled.load(Ordering::Relaxed) {
                    break;
                }
                // Каждая реплика — с активацией «по слову»: сервер сам убирает слово активации из
                // расшифровки. Режим listen_command без предшествующей фразы даёт пустой результат.
                // Итог реплики забираем и озвучиваем параллельно, а следующий поток открываем сразу:
                // если держать поток закрытым до конца озвучки, речь поверх ответа копится в буфер
                // и сервер, получив его разом, не распознаёт фразу.
                if let Some(phrase_id) = s.utterance("keyword").await {
                    let s2 = s.clone();
                    tokio::spawn(async move {
                        s2.deliver(&phrase_id).await;
                    });
                }
                s.turns.fetch_add(1, Ordering::Relaxed);
                if s.cancelled.load(Ordering::Relaxed) {
                    break;
                }
            }
        });
        Ok(json!({"rate": out_rate() as u64, "model": "Маруся"}))
    }

    pub fn feed(&self, id: &str, pcm: &[u8]) {
        if let Some(s) = self.get(id) {
            s.feed(pcm);
        }
    }

    /// Пронести ровно эту фразу голосом Маруси: текстовая фраза с просьбой повторить дословно.
    pub async fn say(&self, id: &str, text: &str) -> Result<(), String> {
        let s = self.get(id).ok_or("разговор закрыт")?;
        let r = s.cloud.text_phrase(&format!("Произнеси ровно эту фразу и ничего больше: «{text}»"), "button").await?;
        s.event("bot", json!(text), false);
        for (_, stream_id) in &r.tts {
            match s.cloud.tts(stream_id).await {
                Ok(pcm) => s.send_audio(&pcm).await,
                Err(e) => eprintln!("marusa: озвучка: {e}"),
            }
        }
        Ok(())
    }

    pub fn close(&self, id: &str) {
        if let Some(s) = self.sessions.lock().unwrap_or_else(|e| e.into_inner()).remove(id) {
            s.cancelled.store(true, Ordering::Relaxed);
            s.tx.lock().unwrap_or_else(|e| e.into_inner()).take();
        }
    }

    fn get(&self, id: &str) -> Option<Arc<Session>> {
        self.sessions.lock().unwrap_or_else(|e| e.into_inner()).get(id).cloned()
    }
}
