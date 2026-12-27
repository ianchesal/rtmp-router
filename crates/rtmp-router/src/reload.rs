//! What a config reload has to do. Pure: `app` carries it out.

use serde::Serialize;

use crate::config::{Config, Destination};

/// The destinations of a new config, by what happens to each. Also the reply to a reload.
#[derive(Debug, Default, PartialEq, Serialize)]
pub struct ReloadPlan {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    /// Restarted: something other than `enabled` differs.
    pub changed: Vec<String>,
    /// Respawned because they had failed.
    pub retried: Vec<String>,
    pub unchanged: Vec<String>,
    /// Parts of the config which differ but only apply at startup.
    pub restart_required: Vec<String>,
    /// The file's `enabled` differs, so it overrides any runtime toggle.
    #[serde(skip)]
    pub enabled_changed: Vec<String>,
}

impl ReloadPlan {
    /// Lists each surviving destination which has failed as retried.
    pub fn retry_failed(&mut self, failed: impl Fn(&str) -> bool) {
        let survivors = self.unchanged.iter().chain(&self.changed);
        self.retried = survivors.filter(|name| failed(name)).cloned().collect();
        self.unchanged.retain(|name| !failed(name));
    }
}

/// Compares destinations by name. `enabled` alone doesn't make one changed.
pub fn diff(old: &[Destination], new: &[Destination]) -> ReloadPlan {
    let mut plan = ReloadPlan::default();
    for dest in new {
        let name = dest.name.clone();
        let Some(before) = old.iter().find(|d| d.name == name) else {
            plan.added.push(name);
            continue;
        };
        if before.enabled != dest.enabled {
            plan.enabled_changed.push(name.clone());
        }
        let same = Destination {
            enabled: dest.enabled,
            ..before.clone()
        } == *dest;
        if same {
            plan.unchanged.push(name);
        } else {
            plan.changed.push(name);
        }
    }
    plan.removed = old
        .iter()
        .filter(|d| !new.iter().any(|n| n.name == d.name))
        .map(|d| d.name.clone())
        .collect();
    plan
}

/// The differences which a running router cannot apply.
pub fn restart_required(old: &Config, new: &Config) -> Vec<String> {
    [
        ("ingest", old.ingest != new.ingest),
        ("api", old.api != new.api),
        (
            "gop_cache_max_bytes",
            old.gop_cache_max_bytes != new.gop_cache_max_bytes,
        ),
    ]
    .into_iter()
    .filter(|(_, differs)| *differs)
    .map(|(part, _)| part.to_owned())
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(ingest: &str, key: &str, destinations: &str) -> Config {
        let toml = format!("[ingest]\nkey_env = \"INGEST\"\n{ingest}\n{destinations}");
        let env = |name: &str| {
            Some(match name {
                "DEST" => key.to_owned(),
                _ => "test-ingest-key".to_owned(),
            })
        };
        Config::from_toml_str(&toml, &env).unwrap()
    }

    fn destinations(key: &str, toml: &str) -> Vec<Destination> {
        config("", key, toml).destinations
    }

    fn custom(name: &str, fields: &str) -> String {
        format!(
            "[[destination]]\nname = \"{name}\"\npreset = \"custom\"\n\
             url = \"rtmp://127.0.0.1:1/live\"\nkey_env = \"DEST\"\n{fields}\n"
        )
    }

    #[test]
    fn unchanged_untouched() {
        let old = destinations("k", &custom("a", ""));
        let plan = diff(&old, &old);
        assert_eq!(
            plan,
            ReloadPlan {
                unchanged: vec!["a".into()],
                ..ReloadPlan::default()
            }
        );
    }

    #[test]
    fn additions_and_removals() {
        let old = destinations("k", &custom("a", ""));
        let new = destinations("k", &custom("b", ""));
        let plan = diff(&old, &new);
        assert_eq!(
            (plan.added, plan.removed),
            (vec!["b".into()], vec!["a".into()])
        );
        assert!(plan.changed.is_empty() && plan.unchanged.is_empty());
    }

    #[test]
    fn key_change_is_change() {
        let toml = custom("a", "");
        let plan = diff(&destinations("old", &toml), &destinations("new", &toml));
        assert_eq!(plan.changed, ["a"]);
        assert!(plan.unchanged.is_empty());
    }

    #[test]
    fn failed_is_retried_even_if_unchanged() {
        let old = destinations(
            "k",
            &(custom("a", "") + &custom("b", "") + &custom("c", "")),
        );
        let new = destinations(
            "k",
            &(custom("a", "") + &custom("b", "") + &custom("c", "max_publish_failures = 1")),
        );
        let mut plan = diff(&old, &new);
        plan.retry_failed(|name| name != "b");
        assert_eq!(plan.retried, ["a", "c"]);
        assert_eq!(plan.unchanged, ["b"]);
        assert_eq!(plan.changed, ["c"]);
    }

    #[test]
    fn enabled_only_change_drops_override() {
        let old = destinations("k", &(custom("a", "") + &custom("b", "")));
        let new = destinations("k", &(custom("a", "enabled = false") + &custom("b", "")));
        let plan = diff(&old, &new);
        assert_eq!(plan.enabled_changed, ["a"]);
        assert_eq!(plan.unchanged, ["a", "b"]);
        assert!(plan.changed.is_empty());
    }

    #[test]
    fn ingest_change_restart_required() {
        let old = config("", "k", &custom("a", ""));
        assert!(restart_required(&old, &old).is_empty());
        let api = "[api]\nlisten = \"127.0.0.1:1\"\n".to_owned() + &custom("a", "");
        let new = config("grace_ms = 1", "k", &api);
        assert_eq!(restart_required(&old, &new), ["ingest", "api"]);
        let mut new = old.clone();
        new.gop_cache_max_bytes = 1;
        assert_eq!(restart_required(&old, &new), ["gop_cache_max_bytes"]);
    }
}
