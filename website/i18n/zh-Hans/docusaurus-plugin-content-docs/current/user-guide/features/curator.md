---
title: 技能固定与快照
sidebar_label: 技能固定与快照
---

# 技能固定与快照

Hermes 不再运行自动 Curator 生命周期。系统不会自动把技能标记为过期、
归档未使用的技能、合并重叠技能，也不会在
`~/.hermes/skills/.archive/` 下写入新项目。

在 Desktop Skills 或 Journey 中删除本地自有技能，是明确且永久的操作。
确认对话框会说明技能无法恢复。受保护的内置技能、捆绑技能、Hub 安装技能
以及外部目录中的技能，仍不允许通过此路径删除。

`hermes curator` 兼容命名空间仅保留四个手动工具：

```bash
hermes curator pin <skill>
hermes curator unpin <skill>
hermes curator backup [--reason TEXT]
hermes curator rollback [BACKUP_ID]
```

`pin` 可防止删除本地自有技能。`backup` 会在
`~/.hermes/skills/.curator_backups/` 下建立明确快照；`rollback` 会在确认后
恢复快照。快照保留设置如下：

```yaml
curator:
  backup:
    enabled: true
    keep: 5
```

原有的 `status`、`run`、`pause`、`resume`、`restore`、
`list-archived`、`archive` 与 `prune` 命令均已停用。
