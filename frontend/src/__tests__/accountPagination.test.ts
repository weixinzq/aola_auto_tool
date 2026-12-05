import { effectScope, nextTick, ref } from 'vue'
import { describe, expect, it } from 'vitest'
import { ACCOUNT_PAGE_SIZE, useAccountPagination } from '../accountPagination'
import type { Account } from '../types'

function sampleAccounts(count: number): Account[] {
  return Array.from({ length: count }, (_, index) => ({
    account_id: String(index + 1),
    label: '账号 ' + (index + 1),
    account: 'test-' + (index + 1),
    char_id: 0,
    zone_index: 1,
  }))
}

describe('useAccountPagination', () => {
  it('keeps one page for an empty list and handles exact page boundaries', () => {
    const scope = effectScope()
    try {
      const accounts = ref<Account[]>([])
      const pagination = scope.run(() => useAccountPagination(accounts))!
      expect(pagination.accountPages.value).toBe(1)
      expect(pagination.visibleAccounts.value).toEqual([])
      accounts.value = sampleAccounts(ACCOUNT_PAGE_SIZE)
      expect(pagination.accountPages.value).toBe(1)
      expect(pagination.visibleAccounts.value).toHaveLength(ACCOUNT_PAGE_SIZE)
      accounts.value = sampleAccounts(ACCOUNT_PAGE_SIZE + 1)
      pagination.accountPage.value = 2
      expect(pagination.accountPages.value).toBe(2)
      expect(pagination.visibleAccounts.value.map(account => account.account_id)).toEqual([
        String(ACCOUNT_PAGE_SIZE + 1),
      ])
    } finally {
      scope.stop()
    }
  })

  it('returns to the last available page when the list shrinks', async () => {
    const scope = effectScope()
    try {
      const accounts = ref(sampleAccounts(ACCOUNT_PAGE_SIZE * 2 + 1))
      const pagination = scope.run(() => useAccountPagination(accounts))!
      pagination.accountPage.value = 3
      accounts.value = sampleAccounts(ACCOUNT_PAGE_SIZE + 1)
      await nextTick()
      expect(pagination.accountPage.value).toBe(2)
      expect(pagination.visibleAccounts.value).toHaveLength(1)
      accounts.value = []
      await nextTick()
      expect(pagination.accountPage.value).toBe(1)
      expect(pagination.visibleAccounts.value).toEqual([])
    } finally {
      scope.stop()
    }
  })
})
