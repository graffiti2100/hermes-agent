// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'

import { DeleteSkillConfirmDialog } from './delete-skill-confirm-dialog'

const deleteLearningNode = vi.fn()

vi.mock('@/hermes', () => ({
  deleteLearningNode: (id: string) => deleteLearningNode(id)
}))

vi.mock('@/store/notifications', () => ({
  notify: vi.fn()
}))

afterEach(() => {
  cleanup()
  vi.clearAllMocks()
})

it('warns that local-skill deletion is permanent and calls the delete API', async () => {
  deleteLearningNode.mockResolvedValue({ ok: true, message: "deleted 'my-skill'" })
  const onApply = vi.fn(() => vi.fn())

  render(
    <DeleteSkillConfirmDialog
      onApply={onApply}
      onClose={vi.fn()}
      open
      skillId="my-skill"
      skillName="my-skill"
    />
  )

  expect(screen.getByText('This permanently deletes the local skill and it cannot be restored.')).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Delete permanently' }))

  await waitFor(() => expect(deleteLearningNode).toHaveBeenCalledWith('my-skill'))
  expect(onApply).toHaveBeenCalledOnce()
})
