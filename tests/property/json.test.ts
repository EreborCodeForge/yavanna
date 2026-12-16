import { describe, expect, it } from 'vitest';
import * as fc from 'fast-check';
import { isJsonValue } from '../../src/contracts/json.js';

describe('property: JSON values', () => {
  it('accepts finite JSON from fast-check jsonValue', () => {
    fc.assert(
      fc.property(fc.jsonValue(), (value) => {
        // fast-check may produce NaN/-0 edge numbers; filter non-finite
        const normalized = JSON.parse(JSON.stringify(value));
        expect(isJsonValue(normalized)).toBe(true);
      }),
      { numRuns: 50 },
    );
  });
});
