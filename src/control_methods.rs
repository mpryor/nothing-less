//! The methods of the control socket, shared by nless and nless-mcp: `ping`
//! lists them, so a bridge of another version can tell what a session has.

pub const METHODS: [&str; 14] = [
    "ping",
    "list_tabs",
    "get_view",
    "get_rows",
    "create_view",
    "focus_tab",
    "close_tab",
    "rename_tab",
    "highlight",
    "show_row",
    "get_unparsed",
    "set_delimiter",
    "disconnect",
    "export_recipe",
];
