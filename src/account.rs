//! Аккаунт устройства в облаке ВК — так же, как приложение «Маруся», только сам плагин:
//! свой идентификатор устройства, анонимный аккаунт (`account/create_anonymous`) и,
//! по желанию, привязка пользователя VK. Ни бэкап, ни приложение не нужны.

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

#[derive(Clone, Debug)]
pub struct Account {
    pub device_id: String,
    pub device_sn: String,
    pub device_ver: String,
    pub session_id: String,
    pub account_id: String,
    /// У анонимной сессии пусто: сервер узнаёт её по одному `session_id`.
    pub secret: String,
    /// 0 — VK не привязан.
    pub vk_user_id: i64,
    path: PathBuf,
}

pub fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    let _ = getrandom::fill(&mut buf);
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

impl Account {
    pub fn load(path: &Path) -> Result<Account, String> {
        if let Ok(text) = fs::read_to_string(path)
            && let Ok(v) = serde_json::from_str::<Value>(&text)
            && v["device_id"].as_str().is_some_and(|s| !s.is_empty())
        {
            return Ok(Account {
                device_id: v["device_id"].as_str().unwrap_or_default().to_owned(),
                device_sn: v["device_sn"].as_str().unwrap_or_default().to_owned(),
                device_ver: v["device_ver"].as_str().unwrap_or("44.90").to_owned(),
                session_id: v["session_id"].as_str().unwrap_or_default().to_owned(),
                account_id: v["account_id"].as_str().unwrap_or_default().to_owned(),
                secret: v["secret"].as_str().unwrap_or_default().to_owned(),
                vk_user_id: v["vk_user_id"].as_i64().unwrap_or(0),
                path: path.to_path_buf(),
            });
        }
        // Идентификатор того же вида, что у стокового агента: ":c:d:capsula_mini:<32 hex>";
        // сервер проверяет только формат, серийный номер в нём не сверяется.
        let acc = Account {
            device_id: format!(":c:d:capsula_mini:{}", random_hex(16)),
            device_sn: random_hex(8).to_uppercase(),
            device_ver: "44.90".into(),
            session_id: String::new(),
            account_id: String::new(),
            secret: String::new(),
            vk_user_id: 0,
            path: path.to_path_buf(),
        };
        acc.save()?;
        Ok(acc)
    }

    pub fn save(&self) -> Result<(), String> {
        let v = json!({
            "device_id": self.device_id,
            "device_sn": self.device_sn,
            "device_ver": self.device_ver,
            "session_id": self.session_id,
            "account_id": self.account_id,
            "secret": self.secret,
            "vk_user_id": self.vk_user_id,
        });
        fs::write(&self.path, serde_json::to_vec_pretty(&v).map_err(|e| e.to_string())?)
            .map_err(|e| format!("запись {}: {e}", self.path.display()))
    }

    /// Забыть аккаунт и привязку (идентификатор устройства остаётся).
    pub fn reset(&mut self) -> Result<(), String> {
        self.session_id.clear();
        self.account_id.clear();
        self.secret.clear();
        self.vk_user_id = 0;
        self.save()
    }
}
