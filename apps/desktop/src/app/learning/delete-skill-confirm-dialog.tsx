import { ConfirmDialog } from '@/components/ui/confirm-dialog'
import { deleteLearningNode } from '@/hermes'
import { type Translations, useI18n } from '@/i18n'
import { notify } from '@/store/notifications'

export const DELETE_SKILL_DESCRIPTION = 'This permanently deletes the local skill and it cannot be restored.'

export function notifySkillDeleted(t: Translations): void {
  notify({ kind: 'success', message: t.skills.skillDeletedMessage, title: t.skills.skillDeletedTitle })
}

export async function deleteLearningSkill(id: string): Promise<void> {
  const res = await deleteLearningNode(id)

  if (!res.ok) {
    throw new Error(res.message || 'Delete failed')
  }
}

/** Fire-and-forget a mutation whose UI already applied optimistically; a failure just rolls it back + reports. */
export function fireOptimistic(action: Promise<void>, rollback: () => void, onFailure: (err: unknown) => void): void {
  void action.catch(err => {
    rollback()
    onFailure(err)
  })
}

interface DeleteSkillConfirmDialogProps {
  /** Apply optimistic UI updates; return rollback if permanent deletion fails. */
  onApply: () => () => void
  onClose: () => void
  onFailure?: (err: unknown, skillName: string) => void
  onSuccess?: () => void
  open: boolean
  skillId: string
  skillName: string
}

/** Shared permanent-delete confirmation for locally owned learned skills. */
export function DeleteSkillConfirmDialog({
  onApply,
  onClose,
  onFailure,
  onSuccess,
  open,
  skillId,
  skillName
}: DeleteSkillConfirmDialogProps) {
  const { t } = useI18n()

  return (
    <ConfirmDialog
      confirmLabel="Delete permanently"
      description={DELETE_SKILL_DESCRIPTION}
      destructive
      dismissOnConfirm
      onClose={onClose}
      onConfirm={() => {
        const rollback = onApply()

        fireOptimistic(
          deleteLearningSkill(skillId).then(() => {
            notifySkillDeleted(t)
            onSuccess?.()
          }),
          rollback,
          err => onFailure?.(err, skillName)
        )
      }}
      open={open}
      title={`Delete ${skillName}?`}
    />
  )
}
