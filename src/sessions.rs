//! Sessions, saved views and recipes (config-cli spec §8–§9).

use crate::app::{App, Severity};

pub fn session_menu(app: &mut App) {
    app.notify("Sessions are not available in this build yet", Severity::Warning);
}

pub fn view_menu(app: &mut App) {
    app.notify("Saved views are not available in this build yet", Severity::Warning);
}

pub fn prompt_submitted(_app: &mut App, _id: &str, _v: &str, _ctx: Option<String>) {}

pub fn select_chosen(_app: &mut App, _id: &str, _v: &str, _ctx: Option<String>) {}

pub fn write_recipe(app: &mut App, path: &str) {
    let steps = crate::stats::recipe_steps(app);
    let path = if path.trim().is_empty() { "view.recipe.json".to_string() } else { path.trim().to_string() };
    let json = serde_json::json!({ "steps": steps });
    match std::fs::write(&path, serde_json::to_string_pretty(&json).unwrap_or_default()) {
        Ok(()) => app.notify(format!("Recipe written to {path}"), Severity::Info),
        Err(e) => app.notify(format!("Could not write {path}: {e}"), Severity::Error),
    }
}
