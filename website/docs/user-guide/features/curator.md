---
title: Skill pinning and snapshots
sidebar_label: Skill pinning and snapshots
---

# Skill pinning and snapshots

Hermes no longer runs an autonomous Curator lifecycle. It does not mark skills
stale, archive unused skills, consolidate overlapping skills, or write new
entries under `~/.hermes/skills/.archive/`.

Deleting a locally owned skill from Desktop Skills or Journey is an explicit,
permanent action. The confirmation dialog states that the skill cannot be
restored. Protected built-ins, bundled skills, hub-installed skills, and skills
from external directories remain outside this delete path.

The `hermes curator` compatibility namespace keeps four manual utilities:

```bash
hermes curator pin <skill>
hermes curator unpin <skill>
hermes curator backup [--reason TEXT]
hermes curator rollback [BACKUP_ID]
```

`pin` protects a locally owned skill from deletion. `backup` creates an explicit
snapshot under `~/.hermes/skills/.curator_backups/`; `rollback` restores a
snapshot after confirmation. Snapshot retention is configured with:

```yaml
curator:
  backup:
    enabled: true
    keep: 5
```

The former `status`, `run`, `pause`, `resume`, `restore`, `list-archived`,
`archive`, and `prune` commands are retired.
