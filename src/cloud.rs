//! Облако ВК (vc.go.mail.ru): аккаунт, привязка VK, фразы и озвучка Маруси.
//!
//! REST (HTTP/1.1): `account/*`, `phrase/create/text`, `phrase/result`, `stream`.
//! gRPC: `Phrase/Speech` — двунаправленный поток речи (init → куски WAV по 80 мс → eos от сервера).
//! Заголовки-метаданные одни и те же: `x-session-id`, `x-device-id`, `x-device-sn`, `x-device-ver`,
//! `authorization: Bearer <secret>` (у анонимной сессии секрета нет).

use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::{OnceCell, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::codec::Streaming;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig};

use crate::account::{Account, random_hex};
use crate::http::{Http, form_urlencoded};

pub const HOST: &str = "vc.go.mail.ru";
pub const VK_APP_ID: &str = "6463690";
/// Зарегистрированный набор прав приложения «Маруся» (тот же, что у стоковой колонки).
pub const VK_SCOPE: &str = "273100826";
pub const REDIRECT_URI: &str = "https://oauth.vk.com/blank.html";
const RATE_OUT: usize = 24_000;

pub mod vk {
    pub mod voice {
        pub mod grpc {
            pub mod front {
                pub mod v1 {
                    pub mod api {
                        pub mod phrase {
                            tonic::include_proto!("vk.voice.grpc.front.v1.api.phrase");
                        }
                        pub mod client_probe {
                            tonic::include_proto!("vk.voice.grpc.front.v1.api.client_probe");
                        }
                    }
                    pub mod model {
                        pub mod client {
                            tonic::include_proto!("vk.voice.grpc.front.v1.model.client");
                        }
                        pub mod options {
                            tonic::include_proto!("vk.voice.grpc.front.v1.model.options");
                        }
                        pub mod phrase_commands {
                            tonic::include_proto!("vk.voice.grpc.front.v1.model.phrase_commands");
                        }
                    }
                    pub mod service {
                        tonic::include_proto!("vk.voice.grpc.front.v1.service");
                    }
                }
            }
        }
    }
}

// prost кладёт типы пакета прямо в модуль пакета (без *_pb2): pb::SpeechRequest,
// pb::speech_request::Kind, request_pb2::RequestAudioOptions и т. д.
pub use vk::voice::grpc::front::v1::api::phrase as pb;
use vk::voice::grpc::front::v1::model::client::DeviceInfo;
use vk::voice::grpc::front::v1::model::options as request_pb2;
use vk::voice::grpc::front::v1::service::phrase_client::PhraseClient;

/// Итог фразы: что услышали, что ответили и чем озвучили.
#[derive(Clone, Debug, Default)]
pub struct PhraseResult {
    pub asr_text: String,
    pub answer: String,
    /// (текст озвучки, stream_id) в порядке команд.
    pub tts: Vec<(String, String)>,
    pub skill: String,
    /// Сервер ждёт следующую фразу без слова активации.
    pub listen: bool,
}

pub struct Cloud {
    http: Http,
    account: std::sync::Mutex<Account>,
    channel: OnceCell<Channel>,
    pub timezone: String,
}

impl Cloud {
    pub fn new(account: Account) -> Result<Self, String> {
        Ok(Self {
            http: Http::new()?,
            account: std::sync::Mutex::new(account),
            channel: OnceCell::new(),
            timezone: read_timezone(),
        })
    }

    pub fn account(&self) -> Account {
        self.account.lock().map(|a| a.clone()).unwrap_or_else(|e| e.into_inner().clone())
    }

    fn update<F: FnOnce(&mut Account)>(&self, f: F) -> Result<Account, String> {
        let mut guard = self.account.lock().map_err(|_| "замок аккаунта")?;
        f(&mut guard);
        let acc = guard.clone();
        drop(guard);
        acc.save()?;
        Ok(acc)
    }

    fn headers(&self) -> Vec<(&'static str, String)> {
        let a = self.account();
        let mut h = vec![
            ("x-session-id", a.session_id.clone()),
            ("x-device-id", a.device_id.clone()),
            ("x-device-sn", a.device_sn.clone()),
            ("x-device-ver", a.device_ver.clone()),
        ];
        if !a.secret.is_empty() {
            h.push(("authorization", format!("Bearer {}", a.secret)));
        }
        h
    }

    fn query(&self, extra: &[(&str, &str)]) -> String {
        let a = self.account();
        let mut pairs: Vec<(&str, &str)> = vec![("session_id", a.session_id.as_str()), ("device_id", a.device_id.as_str())];
        pairs.extend_from_slice(extra);
        form_urlencoded(&pairs)
    }

    async fn get_json(&self, path: &str, extra: &[(&str, &str)]) -> Result<(u16, Value), String> {
        let reply = self.http.request(HOST, "GET", &format!("{path}?{}", self.query(extra)), &self.headers(), &[], Duration::from_secs(20)).await?;
        Ok((reply.status, serde_json::from_slice(&reply.body).map_err(|_| "ответ не JSON")?))
    }

    async fn post_json(&self, path: &str, extra: &[(&str, &str)], content_type: &str, body: Vec<u8>) -> Result<(u16, Value), String> {
        let mut headers = self.headers();
        headers.push(("Content-Type", content_type.to_owned()));
        let reply = self.http.request(HOST, "POST", &format!("{path}?{}", self.query(extra)), &headers, &body, Duration::from_secs(30)).await?;
        Ok((reply.status, serde_json::from_slice(&reply.body).map_err(|_| "ответ не JSON")?))
    }

    async fn post_form(&self, path: &str, extra: &[(&str, &str)], form: &[(&str, &str)]) -> Result<(u16, Value), String> {
        self.post_json(path, extra, "application/x-www-form-urlencoded", form_urlencoded(form).into_bytes()).await
    }

    /// POST без сессии (регистрация): параметры в строке запроса, тело — JSON.
    async fn post_public(&self, path: &str, query: &[(&str, &str)], body: &Value) -> Result<(u16, Value), String> {
        let a = self.account();
        let mut pairs: Vec<(&str, &str)> = vec![("device_id", a.device_id.as_str())];
        pairs.extend_from_slice(query);
        let headers = vec![
            ("x-device-id", a.device_id.clone()),
            ("Content-Type", "application/json".to_owned()),
        ];
        let reply = self.http.request(HOST, "POST", &format!("{path}?{}", form_urlencoded(&pairs)), &headers, serde_json::to_vec(body).map_err(|e| e.to_string())?.as_slice(), Duration::from_secs(30)).await?;
        Ok((reply.status, serde_json::from_slice(&reply.body).map_err(|_| "ответ не JSON")?))
    }

    fn error(v: &Value) -> String {
        v["error"].as_str().or_else(|| v["reason"].as_str()).unwrap_or("неизвестная ошибка").to_owned()
    }

    /// Нет сессии — создать анонимный аккаунт устройства (как приложение при первом запуске).
    pub async fn ensure_account(&self) -> Result<(), String> {
        if !self.account().session_id.is_empty() {
            return Ok(());
        }
        // with_secret — параметр строки запроса (в теле сервер его игнорирует и секрет не выдаёт)
        let (status, v) = self.post_form("/account/create_anonymous", &[("device_id", &self.account().device_id), ("with_secret", "1")], &[]).await?;
        if status != 200 {
            return Err(format!("create_anonymous: {status} {}", Self::error(&v)));
        }
        let session = v["result"]["session_id"].as_str().ok_or("create_anonymous без session_id")?.to_owned();
        let account_id = v["result"]["account_id"].as_str().unwrap_or_default().to_owned();
        let secret = v["result"]["session_secret"].as_str().unwrap_or_default().to_owned();
        self.update(|a| {
            a.session_id = session.clone();
            a.account_id = account_id.clone();
            a.secret = secret.clone();
        })?;
        eprintln!("marusa: создан анонимный аккаунт устройства");
        Ok(())
    }

    pub async fn reset_account(&self) -> Result<(), String> {
        {
            let mut guard = self.account.lock().map_err(|_| "замок аккаунта")?;
            guard.reset()?;
        }
        self.ensure_account().await
    }

    /// Ссылка входа VK — неявный поток приложения «Маруся»: после входа браузер показывает
    /// `blank.html#access_token=…&user_id=…` (секрет приложения не нужен, права включают offline).
    /// Без revoke: если вход в VK уже выполнен и права уже выданы, экран подтверждения пропускается.
    pub fn vk_login_url() -> String {
        let target = format!(
            "https://oauth.vk.com/authorize?{}",
            form_urlencoded(&[
                ("client_id", VK_APP_ID),
                ("redirect_uri", REDIRECT_URI),
                ("display", "page"),
                ("response_type", "token"),
                ("scope", VK_SCOPE),
                ("v", "5.199"),
            ])
        );
        target.replace("%3A%2F%2F", "://").replace("%2F", "/")
    }

    /// Вход через VK как в приложении: `registration/by_vk` (JSON: access_token, user_id; статус
    /// READY) → `reg_token` → `registration/get_session` → сессия устройства с секретом в том же
    /// аккаунте пользователя, что у приложения и стоковой колонки (new_account: false).
    /// Привязывать VK к анонимной сессии через account/vk/link нельзя: облако отвечает
    /// 4030 «You must have an registered account session to do this».
    pub async fn vk_register(&self, access_token: &str, user_id: &str) -> Result<String, String> {
        let (status, v) = self.post_public("/registration/by_vk", &[], &json!({"vk_access_token": access_token, "vk_user_id": user_id})).await?;
        if status != 200 {
            return Err(format!("registration/by_vk: {status} {}", Self::error(&v)));
        }
        let reg = v["result"]["token"].as_str().ok_or_else(|| format!("registration/by_vk без токена (статус {})", v["result"]["status"].as_str().unwrap_or("?")))?;
        // здесь параметры — в строке запроса (в теле сервер отвечает 4002 «Bad param»)
        let (status, v) = self.post_public("/registration/get_session", &[("reg_token", reg), ("with_secret", "1"), ("with_account_info", "1")], &json!({})).await?;
        if status != 200 {
            return Err(format!("registration/get_session: {status} {}", Self::error(&v)));
        }
        let session = v["result"]["session_id"].as_str().ok_or("get_session без session_id")?.to_owned();
        let secret = v["result"]["session_secret"].as_str().ok_or("get_session без session_secret")?.to_owned();
        let account_id = v["result"]["account_id"].as_str().unwrap_or_default().to_owned();
        let name = v["result"]["account"]["username"].as_str().unwrap_or_default().to_owned();
        let uid = user_id.parse::<i64>().unwrap_or(0);
        self.update(|a| {
            a.session_id = session.clone();
            a.secret = secret.clone();
            a.account_id = account_id.clone();
            a.vk_user_id = uid;
        })?;
        eprintln!("marusa: получена зарегистрированная сессия устройства");
        Ok(name)
    }

    /// Привязанный пользователь VK: (id, имя). None — не привязан.
    pub async fn vk_info(&self) -> Result<Option<(i64, String)>, String> {
        let (status, v) = self.get_json("/account/vk/info", &[]).await?;
        if status != 200 {
            return Ok(None);
        }
        let user_id = v["result"]["user_id"].as_i64().unwrap_or(0);
        let _ = self.update(|a| a.vk_user_id = user_id);
        let name = v["result"]["first_name"].as_str().unwrap_or_default().to_owned();
        Ok(Some((user_id, name)))
    }

    /// Текстовая фраза (как «сказали голосом»); возвращает итог сразу.
    pub async fn text_phrase(&self, text: &str, activation: &str) -> Result<PhraseResult, String> {
        self.ensure_account().await?;
        let params = json!({
            "session_id": self.account().session_id,
            "device_id": self.account().device_id,
            "text": text,
            "client_request_id": random_hex(16),
            "activation_type": activation,
            "timezone": self.timezone,
        });
        let boundary = format!("----marusa{}", random_hex(12));
        let body = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"params\"\r\nContent-Type: application/json\r\n\r\n{}\r\n--{boundary}--\r\n",
            serde_json::to_string(&params).map_err(|e| e.to_string())?
        )
        .into_bytes();
        let (status, v) = self.post_json("/phrase/create/text", &[], &format!("multipart/form-data; boundary={boundary}"), body).await?;
        if status != 200 {
            return Err(format!("phrase/create/text: {status} {}", Self::error(&v)));
        }
        parse_result(&v).ok_or_else(|| "фраза без результата".to_owned())
    }

    /// Итог голосовой фразы. Опрос — длинный: пока итога нет, сервер держит запрос до 16 с и отвечает
    /// 500 «Request timeout» (не ошибка — повторять). Итог собирается постепенно: сначала текст,
    /// потом озвучка и, наконец, команда `listen` (разговор продолжается); для «медленных» навыков
    /// (просьба рассказать сказку) это занимает до 30 с. Опрашиваем до `listen` или пока состав
    /// команд не перестанет меняться.
    pub async fn phrase_result(&self, phrase_id: &str, wait: Duration) -> Result<PhraseResult, String> {
        let deadline = tokio::time::Instant::now() + wait;
        let mut last: Option<PhraseResult> = None;
        let mut stable = 0u32;
        let mut last_error = String::new();
        loop {
            let (status, v) = self.get_json("/phrase/result", &[("phrase_id", phrase_id)]).await?;
            if status == 200
                && let Some(r) = parse_result(&v)
            {
                if r.listen {
                    return Ok(r);
                }
                if !r.tts.is_empty() && last.as_ref().is_some_and(|p| p.tts.len() == r.tts.len() && p.answer == r.answer) {
                    stable += 1;
                    if stable >= 2 {
                        return Ok(r);
                    }
                } else {
                    stable = 0;
                }
                last = Some(r);
            } else {
                last_error = format!("{status} {}", Self::error(&v));
            }
            if tokio::time::Instant::now() >= deadline {
                return match last {
                    Some(r) => Ok(r),
                    None => Err(format!("результат фразы не готов: {last_error}")),
                };
            }
            tokio::time::sleep(Duration::from_millis(1200)).await;
        }
    }

    /// Озвучка из `GET /stream`: приходит PCM 24 кГц big-endian, отдаём little-endian.
    pub async fn tts(&self, stream_id: &str) -> Result<Vec<i16>, String> {
        let reply = self.http.request(HOST, "GET", &format!("/stream?{}", self.query(&[("stream_id", stream_id)])), &self.headers(), &[], Duration::from_secs(30)).await?;
        if reply.status != 200 {
            return Err(format!("stream: {}", String::from_utf8_lossy(&reply.body[..reply.body.len().min(120)])));
        }
        Ok(reply.body.chunks_exact(2).map(|c| i16::from_be_bytes([c[0], c[1]])).collect())
    }

    async fn channel(&self) -> Result<Channel, String> {
        self.channel
            .get_or_try_init(|| async {
                Channel::from_shared(format!("https://{HOST}:443")).map_err(|e| e.to_string())?
                    .tls_config(ClientTlsConfig::new().with_webpki_roots()).map_err(|e| e.to_string())?
                    .connect().await.map_err(|e| e.to_string())
            })
            .await
            .map(|c| c.clone())
    }

    /// Открыть поток речи: (ответы сервера, куда слать SpeechRequest).
    pub async fn speech(&self, activation: &str) -> Result<(Streaming<pb::SpeechResponse>, mpsc::Sender<pb::SpeechRequest>), String> {
        self.ensure_account().await?;
        let mut map = MetadataMap::new();
        for (k, v) in self.headers() {
            map.insert(k, MetadataValue::try_from(v.as_str()).map_err(|_| "значение метаданных")?);
        }
        map.insert("x-client-request-id", random_hex(16).parse().map_err(|_| "request id")?);
        let (tx, rx) = mpsc::channel::<pb::SpeechRequest>(64);
        let init = pb::SpeechRequestInit {
            audio_options: Some(request_pb2::RequestAudioOptions {
                format: request_pb2::request_audio_options::AudioFormat::Wave as i32,
            }),
            client_options: Some(request_pb2::RequestClientOptions {
                device_info: Some(DeviceInfo {
                    serial: self.account().device_sn,
                    version: self.account().device_ver,
                    brand: "capsula_mini".into(),
                }),
                timezone: self.timezone.clone(),
                activation_type: activation.into(),
                ..Default::default()
            }),
            mode: pb::speech_request_init::SpeechMode::General as i32,
            keyword_options: Some(request_pb2::RequestKeywordOptions {
                kw_variant: Some(request_pb2::request_keyword_options::KwVariant::NoKw(
                    request_pb2::request_keyword_options::NoKeyword {},
                )),
                ..Default::default()
            }),
            speech_options: Some(pb::SpeechRequestOptions { speech_start_timeout_ms: 8000, ..Default::default() }),
            ..Default::default()
        };
        tx.send(pb::SpeechRequest { kind: Some(pb::speech_request::Kind::Init(init)) }).await.map_err(|_| "поток закрыт")?;
        let mut client = PhraseClient::new(self.channel().await?);
        let mut request = tonic::Request::new(ReceiverStream::new(rx));
        *request.metadata_mut() = map;
        let response = client.speech(request).await.map_err(|e| format!("gRPC: {e}"))?;
        Ok((response.into_inner(), tx))
    }

    /// Кусок звука для gRPC: сервер требует целый WAV-файл в каждом сообщении (16 кГц, PCM16, моно).
    pub fn wav_chunk(pcm: &[u8], n: i32) -> pb::SpeechRequest {
        let mut data = Vec::with_capacity(44 + pcm.len());
        data.extend_from_slice(b"RIFF");
        data.extend_from_slice(&((36 + pcm.len()) as u32).to_le_bytes());
        data.extend_from_slice(b"WAVEfmt ");
        data.extend_from_slice(&16u32.to_le_bytes());
        data.extend_from_slice(&1u16.to_le_bytes()); // PCM
        data.extend_from_slice(&1u16.to_le_bytes()); // моно
        data.extend_from_slice(&16_000u32.to_le_bytes());
        data.extend_from_slice(&32_000u32.to_le_bytes());
        data.extend_from_slice(&2u16.to_le_bytes());
        data.extend_from_slice(&16u16.to_le_bytes());
        data.extend_from_slice(b"data");
        data.extend_from_slice(&(pcm.len() as u32).to_le_bytes());
        data.extend_from_slice(pcm);
        pb::SpeechRequest { kind: Some(pb::speech_request::Kind::Chunk(pb::SpeechRequestChunk { chunk_num: n, data })) }
    }

}

pub const fn out_rate() -> usize {
    RATE_OUT
}

fn parse_result(v: &Value) -> Option<PhraseResult> {
    let result = v.get("result")?;
    let pr = result.get("phrase_result").unwrap_or(result);
    let mut r = PhraseResult {
        asr_text: pr["asr_text"].as_str().unwrap_or_default().to_owned(),
        skill: pr["skill"].as_str().unwrap_or_default().to_owned(),
        ..Default::default()
    };
    for c in pr["commands"].as_array()? {
        match c["type"].as_str().unwrap_or_default() {
            "text" => {
                if r.answer.is_empty() {
                    r.answer = c["text"].as_str().unwrap_or_default().to_owned();
                }
            }
            "tts" => {
                if let Some(id) = c["stream_id"].as_str() {
                    r.tts.push((c["text"].as_str().unwrap_or_default().to_owned(), id.to_owned()));
                }
            }
            "listen" => r.listen = true,
            _ => {}
        }
    }
    Some(r)
}

/// Часовой пояс из /etc/localtime (окружение плагина пустое); запас — Москва.
fn read_timezone() -> String {
    if let Ok(target) = std::fs::read_link("/etc/localtime")
        && let Some(t) = target.to_string_lossy().split("zoneinfo/").nth(1)
        && !t.is_empty()
    {
        return t.to_owned();
    }
    "Europe/Moscow".to_owned()
}

pub fn b64(data: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(data)
}
