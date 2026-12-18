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
