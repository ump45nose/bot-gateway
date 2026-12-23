use std::fs;
use std::path::Path;

const REPLACEMENTS: [(&str, &str); 2] = [
    (
        "API=\"https://api.telegram.org/bot$TG_TOKEN\"",
        "API=\"${TG_API_BASE:-https://api.telegram.org}/bot$TG_TOKEN\"",
    ),
    (
        "API_FILE=\"https://api.telegram.org/file/bot$TG_TOKEN\"",
        "API_FILE=\"${TG_API_BASE:-https://api.telegram.org}/file/bot$TG_TOKEN\"",
    ),
];

/// Add a configurable Bot API base to ShellCrash's existing receiver/sender (`menus/bot_tg.sh`).
pub fn patch_shellcrash(root: &Path) -> Result<bool, String> {
    let path = root.join("menus/bot_tg.sh");
    let old = fs::read_to_string(&path).map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let mut text = old.clone();
    for (source, target) in REPLACEMENTS {
        if text.contains(target) {
            continue;
        }
        if text.matches(source).count() != 1 {
            return Err("ShellCrash receiver version changed; inspect before patching".to_string());
        }
        text = text.replacen(source, target, 1);
    }
    let changed = text != old;
    if changed {
        fs::write(&path, &text).map_err(|e| format!("failed to write {}: {e}", path.display()))?;
    }
    Ok(changed)
}
