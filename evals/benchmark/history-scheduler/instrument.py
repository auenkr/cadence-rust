#!/usr/bin/env python3
"""Add opt-in event counters to the diagnostic image's Tokio and History sources."""
import sys
from pathlib import Path


def insert(path, anchor, replacement):
    path = Path(path)
    source = path.read_text()
    if source.count(anchor) != 1:
        raise RuntimeError(f"{path}: expected one occurrence of {anchor!r}")
    path.write_text(source.replace(anchor, replacement))


def recorder(prefix, names):
    declarations = "\n".join(f"    pub(super) static {name.upper()}: AtomicU64 = AtomicU64::new(0);" for name in names)
    values = ",\n".join(f"{name.upper()}.load(Ordering::Relaxed)" for name in names)
    output = " ".join(f"{name}={{}}" for name in names)
    return f"""
mod scheduler_probe {{
    use std::sync::atomic::{{AtomicU64, Ordering}};
    use std::sync::OnceLock;

{declarations}

    pub(super) fn event(counter: &AtomicU64) {{
        static ENABLED: OnceLock<bool> = OnceLock::new();
        if *ENABLED.get_or_init(|| {{
            if std::env::var_os("CADENCE_HISTORY_SCHEDULER_PROBE").is_none() {{
                return false;
            }}
            std::thread::spawn(|| loop {{
                std::thread::sleep(std::time::Duration::from_secs(1));
                let ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis();
                eprintln!("{prefix} ms={{ms}} {output}", {values});
            }});
            true
        }}) {{
            counter.fetch_add(1, Ordering::Relaxed);
        }}
    }}
}}
"""


def append(path, code):
    with Path(path).open("a") as out:
        out.write(code)


if sys.argv[1] == "tokio":
    worker = Path(sys.argv[2]) / "src/runtime/scheduler/multi_thread/worker.rs"
    append(worker, recorder("history-tokio-scheduler", ["offered", "reclaimed"]))
    insert(worker, "        cx.worker.core.set(core);",
           "        scheduler_probe::event(&scheduler_probe::OFFERED);\n        cx.worker.core.set(core);")
    insert(worker, "                        if core.is_some() {",
           "                        if core.is_some() {\n"
           "                            scheduler_probe::event(&scheduler_probe::RECLAIMED);")
else:
    if len(sys.argv) == 3 and sys.argv[2] == "sqlite-executor":
        anchor = "                    backend.clone().with_sqlite_read_executor()?,"
        insert("crates/cadence-history/src/wiring/assembly/env.rs", anchor,
               '                    if std::env::var_os("CADENCE_DIAGNOSTIC_DIRECT_SQLITE_READ").is_some() {\n'
               "                        backend.clone()\n"
               "                    } else {\n"
               "                        backend.clone().with_sqlite_read_executor()?\n"
               "                    },")
    backend = Path("crates/cadence-persistence/src/history_sql_backend.rs")
    for name in ("transaction", "autocommit", "autocommit_once"):
        anchor = f"    pub fn {name}<T>("
        insert(backend, anchor, "    #[track_caller]\n" + anchor)
    for counter in ("TRANSACTIONS", "AUTOCOMMITS"):
        if counter == "AUTOCOMMITS":
            anchor = "    fn autocommit_with_retries<T>("
            insert(backend, anchor, "    #[track_caller]\n" + anchor)
        anchor = f"        sql_stats::count(&sql_stats::{counter});"
        insert(backend, anchor, anchor + "\n        if self.is_sqlite() { sqlite_site_probe(); }")
    append(backend, r'''
#[track_caller]
fn sqlite_site_probe() {
    use std::collections::BTreeMap;
    use std::sync::{Mutex, OnceLock};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    type Sites = BTreeMap<(&'static str, u32), u64>;
    static COUNTS: OnceLock<Option<Mutex<Sites>>> = OnceLock::new();
    let Some(counts) = COUNTS.get_or_init(|| {
        std::env::var_os("CADENCE_HISTORY_SCHEDULER_PROBE")?;
        std::thread::spawn(|| loop {
            std::thread::sleep(Duration::from_secs(1));
            let ms = SystemTime::now().duration_since(UNIX_EPOCH)
                .unwrap_or_default().as_millis();
            let snapshot = COUNTS.get().unwrap().as_ref().unwrap().lock().unwrap().clone();
            let fields = snapshot.iter().map(|((file, line), value)| {
                format!("{}:{line}={value}", file.rsplit('/').next().unwrap())
            }).collect::<Vec<_>>().join(" ");
            eprintln!("history-sqlite-sites ms={ms} {fields}");
        });
        Some(Mutex::new(BTreeMap::new()))
    }) else {
        return;
    };
    let site = std::panic::Location::caller();
    *counts.lock().unwrap().entry((site.file(), site.line())).or_default() += 1;
}
''')

    queue = Path("crates/cadence-history/src/queuev2/virtual_queue.rs")
    append(queue, recorder("history-virtual-queue", ["turn", "no_slice", "loaded_empty", "loaded_nonempty"]))
    insert(queue, '                    crate::pump_trace!("v1_vq_notified");',
           '                    scheduler_probe::event(&scheduler_probe::TURN);\n'
           '                    crate::pump_trace!("v1_vq_notified");')
    insert(queue, "            None => return,\n            Some(s) => s.clone(),",
           "            None => {\n"
           "                scheduler_probe::event(&scheduler_probe::NO_SLICE);\n"
           "                return;\n"
           "            }\n"
           "            Some(s) => s.clone(),")
    insert(queue, "        let n_tasks = tasks.len();",
           "        let n_tasks = tasks.len();\n"
           "        scheduler_probe::event(if n_tasks == 0 {\n"
           "            &scheduler_probe::LOADED_EMPTY\n"
           "        } else {\n"
           "            &scheduler_probe::LOADED_NONEMPTY\n"
           "        });")

    queue = Path("crates/cadence-history/src/queuev2/queue_immediate.rs")
    append(queue, recorder("history-immediate-queue", ["notify", "notify_empty", "timer", "timer_empty"]))
    insert(queue, "            let new_tasks = self.base.process_new_tasks().await;",
           "            scheduler_probe::event(&scheduler_probe::TIMER);\n"
           "            let new_tasks = self.base.process_new_tasks().await;\n"
           "            if !new_tasks {\n"
           "                scheduler_probe::event(&scheduler_probe::TIMER_EMPTY);\n"
           "            }")
    insert(queue, "                    let added = self.base.process_new_tasks().await;",
           "                    scheduler_probe::event(&scheduler_probe::NOTIFY);\n"
           "                    let added = self.base.process_new_tasks().await;\n"
           "                    if !added {\n"
           "                        scheduler_probe::event(&scheduler_probe::NOTIFY_EMPTY);\n"
           "                    }")
