//! Плагин «Маруся» для YaJarvis: голос и распознавание Маруси (облако ВК) как голосовой режим
//! ассистента (`provides: ["realtime"]`, api 2) плюс инструмент `ask_marusa`.
//!
//! Авторизация — как в приложении «Маруся», только сама колонка: плагин создаёт себе анонимный
//! аккаунт устройства, а привязку VK делает из панели кнопкой «Войти через VK» (OAuth-код →
//! `account/vk/link`). Ни бэкап стока, ни телефон с приложением не нужны.
//!
//! Ручной режим (без ядра): `marusa-plugin ask «вопрос»`, `voice файл.wav`, `status`, `login <код>`.

mod account;
mod cloud;
mod http;
mod realtime;

use std::path::Path;
use std::sync::Arc;

use base64::Engine as _;
use jarvis_plugin_sdk::{Plugin, Response, Value, json, process::{self, HostLink}};

use crate::account::Account;
use crate::cloud::{Cloud, VK_SCOPE, out_rate};
use crate::realtime::Realtime;

const ACCOUNT_FILE: &str = "account.json";

struct Marusa {
    host: HostLink,
    cloud: Arc<Cloud>,
    rt: Arc<Realtime>,
}

impl Plugin for Marusa {
    fn tools(&self) -> Vec<Value> {
        vec![json!({
            "type": "function",
            "name": "ask_marusa",
            "description": "Задать вопрос Марусе — голосовому помощнику ВК из облака VK Капсулы (её навыки, погода, новости, музыка). Возвращает её ответ текстом.",
            "parameters": {
                "type": "object",
                "properties": {
                    "question": {"type": "string", "description": "Вопрос Марусе своими словами"}
                },
                "required": ["question"]
            }
        })]
    }

    fn request(&self, method: &str, params: Value) -> Response<'_> {
        let method = method.to_owned();
        let host = self.host.clone();
        let cloud = self.cloud.clone();
        let rt = self.rt.clone();
        Box::pin(async move {
            let id = params["id"].as_str().unwrap_or_default().to_owned();
            match method.as_str() {
                "realtime.open" => rt.open(host, &id).await,
                "realtime.feed" => {
                    let pcm = params["pcm"].as_str().unwrap_or_default();
                    if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(pcm) {
                        rt.feed(&id, &bytes);
                    }
                    Ok(Value::Null)
                }
                "realtime.say" => {
                    let text = params["text"].as_str().unwrap_or_default();
                    rt.say(&id, text).await?;
                    Ok(Value::Null)
                }
                "realtime.close" => {
                    rt.close(&id);
                    Ok(Value::Null)
                }
                "tool" if params["name"] == "ask_marusa" => {
                    let question = params["arguments"]["question"].as_str().unwrap_or_default().trim();
                    if question.is_empty() {
                        return Err("Нужен вопрос".into());
                    }
                    let r = cloud.text_phrase(question, "button").await?;
                    let answer = if r.answer.is_empty() {
                        r.tts.iter().find(|(t, _)| !t.is_empty()).map(|(t, _)| realtime::plain(t)).unwrap_or_default()
                    } else {
                        r.answer
                    };
                    if answer.is_empty() {
                        Err("Маруся не ответила".into())
                    } else {
                        Ok(json!(answer))
                    }
                }
                "panel.action" => panel_action(&cloud, &params).await,
                _ => Ok(Value::Null),
            }
        })
    }
}

fn prompt(step: &str, kind: &str, label: &str, options: Value) -> Value {
    let mut p = json!({"step": step, "type": kind, "label": label});
    if !options.is_null() {
        p["options"] = options;
    }
    p
}

const CODE_PROMPT: (&str, &str, &str) = ("code", "text", "Адрес страницы после входа в VK (вся ссылка)");

async fn panel_action(cloud: &Arc<Cloud>, params: &Value) -> Result<Value, String> {
    let action = params["action"].as_str().unwrap_or_default();
    let step = params["step"].as_str().unwrap_or_default();
    let value = params["value"].as_str().unwrap_or_default().trim().to_owned();
    match (action, step) {
        ("vk-login", "") => Ok(json!({
            "message": format!(
                "1) Откройте ссылку и войдите в VK:\n«{}»\n2) После входа откроется пустая страница. Скопируйте её адрес целиком (в нём access_token=…) и вставьте в поле ниже. Ссылка действует один раз.",
                Cloud::vk_login_url()
            ),
            "prompt": prompt(CODE_PROMPT.0, CODE_PROMPT.1, CODE_PROMPT.2, Value::Null)
        })),
        ("vk-login", "code") => {
            let login = parse_login(&value);
            if login.token.is_empty() || login.user_id.is_empty() {
                return Ok(json!({
                    "message": "В вставленном тексте нет access_token и user_id. Нужна вся ссылка после входа (начинается с https://oauth.vk.com/blank.html#).",
                    "prompt": prompt(CODE_PROMPT.0, CODE_PROMPT.1, CODE_PROMPT.2, Value::Null)
                }));
            }
            match cloud.vk_register(&login.token, &login.user_id).await {
                Ok(name) => Ok(json!({"message": if name.is_empty() { "Готово: аккаунт устройства зарегистрирован, VK привязан.".to_owned() } else { format!("Готово: VK привязан ({name}). Теперь Маруся знает ваш аккаунт.") }})),
                Err(e) => Ok(json!({"message": format!("Не получилось: {e}. Войдите по значку «код» ещё раз — адрес действует один раз."),
                    "prompt": prompt(CODE_PROMPT.0, CODE_PROMPT.1, CODE_PROMPT.2, Value::Null)})),
            }
        }
        ("status", _) => {
            let a = cloud.account();
            let account = if a.session_id.is_empty() { "не создан".to_owned() } else { format!("готов (id устройства …{}{})", &a.device_id[a.device_id.len().saturating_sub(6)..], if a.secret.is_empty() { ", анонимная сессия" } else { "" }) };
            let vk = match cloud.vk_info().await {
                Ok(Some((_, name))) => format!("привязан ({name})"),
                Ok(None) => "не привязан — нажмите «Войти через VK»".to_owned(),
                Err(e) => format!("не проверить: {e}"),
            };
            Ok(json!({"message": format!("Аккаунт устройства: {account}. VK: {vk}. Права приложения {VK_SCOPE}.\nГолосовой режим: выберите «Маруся» в профиле ассистента.")}))
        }
        ("reset", "") => Ok(json!({
            "message": "Текущий аккаунт устройства и привязка VK будут забыты, будет создан новый анонимный аккаунт. Продолжить?",
            "prompt": prompt("confirm", "select", "Новый аккаунт устройства", json!([{"value": "yes", "label": "Да, начать заново"}, {"value": "no", "label": "Отмена"}]))
        })),
        ("reset", "confirm") => {
            if value == "yes" {
                cloud.reset_account().await?;
                Ok(json!({"message": "Готово: новый аккаунт устройства создан. VK можно привязать кнопкой «Войти через VK»."}))
            } else {
                Ok(json!({"message": "Отменено."}))
            }
        }
        _ => Ok(json!({"message": "Неизвестное действие"})),
    }
}

/// Данные входа из вставленной ссылки `blank.html#access_token=…&user_id=…&state=…`.
struct Login {
    token: String,
    user_id: String,
}

fn parse_login(value: &str) -> Login {
    let get = |key: &str| -> Option<String> {
        let from = |s: &str| s.split(['?', '&', '#']).find_map(|p| p.strip_prefix(key).map(|v| v.to_owned()));
        from(value).or_else(|| from(&urldecode(value)))
    };
    Login {
        token: get("access_token=").unwrap_or_default(),
        user_id: get("user_id=").unwrap_or_default(),
    }
}

fn urldecode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(v) = u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("zz"), 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn open_cloud(dir: &Path) -> Result<Arc<Cloud>, String> {
    let account = Account::load(&dir.join(ACCOUNT_FILE))?;
    Ok(Arc::new(Cloud::new(account)?))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    // Один криптопровайдер на процесс — у нас и у tonic один и тот же (ring).
    #[allow(deprecated)] // ring без постквантовых алгоритмов — тот же провайдер, что у tonic
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let args: Vec<String> = std::env::args().collect();
    if args.len() >= 2 {
        let code = cli(&args[1], &args[2..]).await;
        std::process::exit(code);
    }
    let dir = std::env::current_dir()?;
    process::serve_rpc(move |init, host| {
        let _ = &init;
        let cloud = open_cloud(&dir)?;
        Ok(Box::new(Marusa {
            host,
            cloud: cloud.clone(),
            rt: Arc::new(Realtime::new(cloud.clone())),
        }))
    })
    .await
}

/// Ручная проверка без ядра: ask / voice / status / login. Возвращает код выхода.
async fn cli(command: &str, rest: &[String]) -> i32 {
    let dir = std::env::current_dir().unwrap_or_else(|_| ".".into());
    let cloud = match open_cloud(&dir) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("маруся: {e}");
            return 2;
        }
    };
    let ok = match command {
        "status" => {
            if let Err(e) = cloud.ensure_account().await {
                eprintln!("аккаунт: {e}");
                return 2;
            }
            let vk = match cloud.vk_info().await {
                Ok(Some((id, _))) => format!("привязан, id {id}"),
                Ok(None) => "не привязан".to_owned(),
                Err(e) => format!("ошибка: {e}"),
            };
            eprintln!("аккаунт готов, сессия …{}; VK {vk}", &cloud.account().session_id[cloud.account().session_id.len().saturating_sub(6)..]);
            0
        }
        "login" => {
            let login = parse_login(rest.first().map(String::as_str).unwrap_or_default());
            if login.token.is_empty() {
                eprintln!("укажите ссылку после входа (access_token=…&user_id=…)");
                return 2;
            }
            match cloud.vk_register(&login.token, &login.user_id).await {
                Ok(name) => {
                    eprintln!("VK привязан: {name}");
                    0
                }
                Err(e) => {
                    eprintln!("ошибка: {e}");
                    1
                }
            }
        }
        "ask" => {
            let text = rest.join(" ");
            match cloud.text_phrase(&text, "button").await {
                Ok(r) => {
                    eprintln!("распознано: {}", r.asr_text);
                    eprintln!("ответ: {}", r.answer);
                    for (t, id) in &r.tts {
                        eprintln!("озвучка {id}: {}", realtime::plain(t));
                    }
                    0
                }
                Err(e) => {
                    eprintln!("ошибка: {e}");
                    1
                }
            }
        }
        "voice" => {
            let Some(path) = rest.first() else {
                eprintln!("укажите WAV 16 кГц моно");
                return 2;
            };
            let pcm = match read_wav(path) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("{e}");
                    return 2;
                }
            };
            let t0 = std::time::Instant::now();
            let (mut responses, tx) = match cloud.speech("keyword").await {
                Ok(x) => x,
                Err(e) => {
                    eprintln!("поток: {e}");
                    return 1;
                }
            };
            let mut pcm = pcm;
            pcm.extend(std::iter::repeat_n(0u8, 16_000 * 2 * 8 / 10));
            let mut n = 0;
            for chunk in pcm.chunks(2560) {
                let _ = tx.send(cloud::Cloud::wav_chunk(chunk, n)).await;
                n += 1;
                tokio::time::sleep(std::time::Duration::from_millis(80)).await;
            }
            let mut phrase_id = None;
            loop {
                match responses.message().await {
                    Ok(Some(r)) => match &r.kind {
                        Some(cloud::pb::speech_response::Kind::Init(i)) => phrase_id = Some(i.phrase_id.clone()),
                        Some(cloud::pb::speech_response::Kind::Finish(_)) => break,
                        _ => {}
                    },
                    Ok(None) => break,
                    Err(e) => {
                        eprintln!("поток: {e}");
                        break;
                    }
                }
            }
            loop {
                match tokio::time::timeout(std::time::Duration::from_secs(3), responses.message()).await {
                    Ok(Ok(Some(_))) => continue,
                    _ => break,
                }
            }
            let Some(phrase_id) = phrase_id else {
                eprintln!("сервер не принял реплику");
                return 1;
            };
            let r = match cloud.phrase_result(&phrase_id, std::time::Duration::from_secs(15)).await {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("{e}");
                    return 1;
                }
            };
            eprintln!("распознано: {} | навык {} | {:.2} с", r.asr_text, r.skill, t0.elapsed().as_secs_f64());
            eprintln!("ответ: {}", r.answer);
            for (i, (_, id)) in r.tts.iter().enumerate() {
                match cloud.tts(id).await {
                    Ok(pcm) => {
                        let name = format!("marusa_answer_{i}.wav");
                        if write_wav(&name, &pcm, out_rate()).is_ok() {
                            eprintln!("озвучка: {name}, {:.1} с", pcm.len() as f64 / out_rate() as f64);
                        }
                    }
                    Err(e) => eprintln!("озвучка {id}: {e}"),
                }
            }
            0
        }
        _ => {
            eprintln!("команды: ask «вопрос» | voice файл.wav | status | login <код>");
            2
        }
    };
    ok
}

fn read_wav(path: &str) -> Result<Vec<u8>, String> {
    let data = std::fs::read(path).map_err(|e| e.to_string())?;
    let mut pos = 12;
    while pos + 8 <= data.len() {
        let id = &data[pos..pos + 4];
        let len = u32::from_le_bytes([data[pos + 4], data[pos + 5], data[pos + 6], data[pos + 7]]) as usize;
        if id == b"data" {
            return Ok(data[pos + 8..(pos + 8 + len).min(data.len())].to_vec());
        }
        pos += 8 + len + (len & 1);
    }
    Err("в WAV нет блока data".into())
}

fn write_wav(path: &str, pcm: &[i16], rate: usize) -> std::io::Result<()> {
    let mut out = Vec::with_capacity(44 + pcm.len() * 2);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&((36 + pcm.len() * 2) as u32).to_le_bytes());
    out.extend_from_slice(b"WAVEfmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&(rate as u32).to_le_bytes());
    out.extend_from_slice(&((rate * 2) as u32).to_le_bytes());
    out.extend_from_slice(&2u16.to_le_bytes());
    out.extend_from_slice(&16u16.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&((pcm.len() * 2) as u32).to_le_bytes());
    for v in pcm {
        out.extend_from_slice(&v.to_le_bytes());
    }
    std::fs::write(path, out)
}
