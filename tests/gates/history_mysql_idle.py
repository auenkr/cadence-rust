"""Apply the benchmark's default-store pool settings to Rust History only."""

import json


def history_mysql_idle20(work, config, plugin):
    default_limits = "        maxConns: 20\n        maxIdleConns: 20\n"
    if plugin != "mysql" or config.count(default_limits) != 1:
        raise ValueError("History idle-pool gate requires one default MySQL store")
    # The performance arms both inherit unlimited maxConns. Other services
    # and the visibility store retain their normal gate configuration.
    history = config.replace(default_limits, "        maxIdleConns: 20\n", 1)
    path = work / "rust-history.yaml"
    path.write_text(history)
    (work / "history-mysql-idle.json").write_text(json.dumps({
        "service": "rust-history", "store": "mysql-default",
        "maxConns": "unset", "maxIdleConns": 20,
    }, indent=2) + "\n")
    return path, history
