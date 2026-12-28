use std::{
    collections::HashMap,
    fs::File,
    io::{BufReader, Read},
    path::Path,
};

use serde::{Deserialize, Deserializer, de::Visitor};

// Native plugins run in <YaJarvis data>/plugins/<id>/data. The bridge
// supplies the current profile's identity, but no provider configuration.
pub fn describe(bridge_profile: Option<(&str, &str)>) -> String {
    let local = std::env::current_dir().ok().and_then(|cwd| {
        let root = core_directory(&cwd)?;
        let settings: CoreSettings = read_json(&root.join("settings.json"))?;
        settings.describe(root, bridge_profile.map(|(id, _)| id))
    });
    local.unwrap_or_else(|| match bridge_profile {
        Some((_, name)) => format!(
            "Активный профиль «{}». Не удалось проверить его подключения.",
            label(name)
        ),
        None => "Не удалось определить активный профиль YaJarvis.".into(),
    })
}

fn core_directory(cwd: &Path) -> Option<&Path> {
    let plugin = cwd.parent()?;
    let plugins = plugin.parent()?;
    if cwd.file_name()? == "data"
        && plugin.file_name()? == "agent-probe"
        && plugins.file_name()? == "plugins"
    {
        plugins.parent()
    } else {
        None
    }
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Option<T> {
    const LIMIT: u64 = 4 * 1024 * 1024;
    let file = File::open(path).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > LIMIT {
        return None;
    }
    serde_json::from_reader(BufReader::new(file.take(LIMIT))).ok()
}

// Capture the presence of a credential without keeping the credential.
#[derive(Default)]
struct Present(bool);

impl<'de> Deserialize<'de> for Present {
    fn deserialize<D: Deserializer<'de>>(reader: D) -> Result<Self, D::Error> {
        struct Presence;
        impl Visitor<'_> for Presence {
            type Value = Present;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a credential string")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Present, E> {
                Ok(Present(!value.trim().is_empty()))
            }

            fn visit_unit<E: serde::de::Error>(self) -> Result<Present, E> {
                Ok(Present(false))
            }
        }
        reader.deserialize_any(Presence)
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Subscription {
    refresh: Present,
    account: Present,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct CoreSettings {
    active: String,
    profiles: Vec<Profile>,
    chatgpt: Option<Subscription>,
    openai_key: Present,
    gemini_key: Present,
    gemini_keys: Vec<Present>,
    grok_key: Present,
    elevenlabs_key: Present,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Profile {
    id: String,
    name: String,
    engine: String,
    mode: String,
    llm_engine: Option<String>,
    llm_plugin: Option<String>,
}

impl CoreSettings {
    fn describe(&self, root: &Path, bridge_id: Option<&str>) -> Option<String> {
        let profile = match bridge_id {
            Some(id) => self.profiles.iter().find(|profile| profile.id == id),
            None => self
                .profiles
                .iter()
                .find(|profile| profile.id == self.active)
                .or_else(|| self.profiles.first()),
        }?;
        let (kind, id) = if profile.engine != "eleven_realtime"
            && (profile.mode == "classic"
                || matches!(profile.engine.as_str(), "elevenlabs" | "classic"))
        {
            ("Свой пайплайн, ответы", self.text_provider(profile))
        } else {
            ("Голосовой режим", profile.engine.as_str())
        };
        let name = label(&profile.name);
        let service = self.service(root, id);
        Some(format!("Активный профиль «{name}». {kind}: {service}."))
    }

    fn text_provider<'a>(&self, profile: &'a Profile) -> &'a str {
        if let Some(explicit) = [profile.llm_engine.as_deref(), profile.llm_plugin.as_deref()]
            .into_iter()
            .flatten()
            .find(|id| !id.is_empty())
        {
            return explicit;
        }
        // The automatic text route in YaJarvis 0.11.8 first tries the
        // profile's provider, then OpenAI, Gemini, Grok and ChatGPT.
        let preferred = match profile.engine.as_str() {
            "live" | "" => "openai",
            id => id,
        };
        if self.text_configured(preferred) {
            return preferred;
        }
        ["openai", "gemini", "grok", "chatgpt"]
            .into_iter()
            .find(|id| self.text_configured(id))
            .unwrap_or("")
    }

    fn text_configured(&self, id: &str) -> bool {
        match id {
            "chatgpt" => self.signed_in(),
            "openai" => self.openai_key.0,
            "gemini" => self.gemini_key.0 || self.gemini_keys.first().is_some_and(|key| key.0),
            "grok" => self.grok_key.0,
            _ => false,
        }
    }

    fn signed_in(&self) -> bool {
        self.chatgpt
            .as_ref()
            .is_some_and(|account| account.refresh.0 && account.account.0)
    }

    fn service(&self, root: &Path, id: &str) -> String {
        let (name, key_set) = match id {
            "chatgpt" => {
                let status = if self.signed_in() {
                    "вход выполнен"
                } else {
                    "вход не выполнен"
                };
                return format!("Подписка ChatGPT — {status}");
            }
            "openai" | "live" => ("OpenAI", self.openai_key.0),
            "gemini" => (
                "Gemini",
                self.gemini_keys.iter().any(|key| key.0) || self.gemini_key.0,
            ),
            "grok" => ("Grok", self.grok_key.0),
            "eleven_realtime" | "elevenlabs" => ("ElevenLabs", self.elevenlabs_key.0),
            "local" => return "локально, внешняя модель отключена".into(),
            "" => return "сервис не настроен".into(),
            id => return plugin_service(root, id),
        };
        let status = if key_set {
            "ключ настроен"
        } else {
            "ключ не настроен"
        };
        format!("{name} — {status}")
    }
}

fn plugin_service(root: &Path, id: &str) -> String {
    #[derive(Deserialize)]
    struct Plugin {
        name: String,
    }
    #[derive(Deserialize)]
    struct State {
        enabled: bool,
    }

    if id.len() > 64
        || !id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    {
        return "неизвестный сервис".into();
    }
    let manifest = root.join("plugins").join(id).join("plugin.json");
    let plugin = read_json::<Plugin>(&manifest);
    let name = label(plugin.as_ref().map_or(id, |plugin| plugin.name.as_str()));
    let enabled = read_json::<HashMap<String, State>>(&root.join("plugins.json"))
        .and_then(|mut states| states.remove(id))
        .map(|state| state.enabled);
    let status = match (plugin, enabled) {
        (Some(_), Some(true)) => "плагин включён, доступ к сервису не проверен",
        (Some(_), Some(false)) => "плагин выключен",
        (None, _) if manifest.try_exists().ok() == Some(false) => "плагин не найден",
        _ => "не удалось проверить состояние плагина",
    };
    format!("{name} — {status}")
}

fn label(text: &str) -> String {
    text.trim()
        .chars()
        .filter(|ch| !ch.is_control())
        .take(48)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, path::PathBuf};

    #[test]
    fn reports_the_selected_profile_and_only_its_connection() {
        let settings: CoreSettings = serde_json::from_str(
            r#"{
                "active":"chat","chatgpt":{"refresh":"test-refresh","account":"test-account"},
                "openai_key":"","gemini_keys":["test-key"],"grok_key":"test-grok",
                "profiles":[
                    {"id":"chat","name":"Алиса","engine":"chatgpt"},
                    {"id":"gem","name":"Gemini","engine":"gemini"},
                    {"id":"open","name":"OpenAI","engine":"live"},
                    {"id":"grok","name":"Grok","engine":"grok"},
                    {"id":"classic","name":"Текст","mode":"classic","engine":"classic"},
                    {"id":"explicit","name":"Текст","mode":"classic","llm_engine":"openai"}
                ]
            }"#,
        )
        .unwrap();
        let root = Path::new(".");
        assert_eq!(
            settings.describe(root, None).as_deref(),
            Some("Активный профиль «Алиса». Голосовой режим: Подписка ChatGPT — вход выполнен.")
        );
        for (id, message) in [
            ("gem", "Голосовой режим: Gemini — ключ настроен."),
            ("open", "Голосовой режим: OpenAI — ключ не настроен."),
            ("grok", "Голосовой режим: Grok — ключ настроен."),
            ("classic", "Свой пайплайн, ответы: Gemini — ключ настроен."),
            (
                "explicit",
                "Свой пайплайн, ответы: OpenAI — ключ не настроен.",
            ),
        ] {
            let result = settings.describe(root, Some(id)).unwrap();
            assert!(result.ends_with(message), "{result}");
            assert!(!result.contains("test-"));
        }
        assert_eq!(settings.describe(root, Some("missing")), None);
        let signed_out: CoreSettings = serde_json::from_str(
            r#"{"chatgpt":null,"profiles":[{"id":"chat","name":"Алиса","engine":"chatgpt"}]}"#,
        )
        .unwrap();
        assert!(
            signed_out
                .describe(root, None)
                .unwrap()
                .ends_with("вход не выполнен.")
        );
    }

    #[test]
    fn reports_selected_third_party_provider_and_reads_its_switch_each_time() {
        let root = std::env::temp_dir().join(format!(
            "agent-assistant-{}",
            crate::control::token().unwrap()
        ));
        let root_guard = RemoveFixture(root);
        let root = &root_guard.0;
        let plugin = root.join("plugins").join("lua-deepseek");
        fs::create_dir_all(&plugin).unwrap();
        fs::write(plugin.join("plugin.json"), r#"{"name":"DeepSeek"}"#).unwrap();
        let settings: CoreSettings = serde_json::from_str(
            r#"{"profiles":[{"id":"p1","name":"Свой","mode":"classic","llm_plugin":"lua-deepseek"}]}"#,
        ).unwrap();
        for (switch, expected) in [
            (false, "плагин выключен"),
            (true, "плагин включён, доступ к сервису не проверен"),
        ] {
            fs::write(root.join("plugins.json"), format!(r#"{{"lua-deepseek":{{"enabled":{switch},"settings":{{"api_key":"test-only"}}}}}}"#)).unwrap();
            let result = settings.describe(root, Some("p1")).unwrap();
            assert!(
                result.ends_with(&format!("DeepSeek — {expected}.")),
                "{result}"
            );
            assert!(!result.contains("test-only"));
        }
        let data = root.join("plugins").join("agent-probe").join("data");
        assert_eq!(core_directory(&data), Some(root.as_path()));
        assert_eq!(core_directory(root), None);
    }

    struct RemoveFixture(PathBuf);

    impl Drop for RemoveFixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}
