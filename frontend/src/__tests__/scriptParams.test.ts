import { describe, expect, it } from 'vitest'
import { scriptParams } from '../scriptParams'

describe('scriptParams', () => {
  it('treats blank input as empty and keeps nested object values', () => {
    expect(scriptParams('')).toEqual({})
    expect(scriptParams('  \n')).toEqual({})
    expect(scriptParams('{"stage":2,"nested":{"items":[1.5,"字",true,null]}}')).toEqual({
      stage: 2, nested: { items: [1.5, '字', true, null] },
    })
  })

  it('rejects malformed JSON and non-object roots', () => {
    expect(() => scriptParams('{"stage":}')).toThrow('参数 JSON 格式错误')
    for (const invalid of ['null', '[]', '3', '"text"', 'true']) {
      expect(() => scriptParams(invalid)).toThrow('参数必须为 JSON 对象')
    }
  })

  it('rejects unsafe and non-finite numbers at any depth', () => {
    expect(scriptParams('{"value":9007199254740991}')).toEqual({ value: Number.MAX_SAFE_INTEGER })
    for (const invalid of ['{"value":9007199254740992}', '{"nested":[1e309]}']) {
      expect(() => scriptParams(invalid)).toThrow('参数包含无效或超出安全范围的数字')
    }
  })
})
