/**
 * JSON-serializable values supported by Yavanna payloads and results.
 * No functions, streams, cyclic refs, NaN, or BigInt.
 */
export type JsonPrimitive = string | number | boolean | null;

export type JsonValue = JsonPrimitive | JsonObject | JsonArray;

export interface JsonObject {
  readonly [key: string]: JsonValue;
}

export type JsonArray = readonly JsonValue[];

export function isJsonPrimitive(value: unknown): value is JsonPrimitive {
  return (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean' ||
    (typeof value === 'number' && Number.isFinite(value))
  );
}

export function isJsonValue(value: unknown): value is JsonValue {
  if (isJsonPrimitive(value)) return true;
  if (Array.isArray(value)) return value.every(isJsonValue);
  if (value !== null && typeof value === 'object') {
    if (Object.getPrototypeOf(value) !== Object.prototype && Object.getPrototypeOf(value) !== null) {
      return false;
    }
    return Object.values(value as Record<string, unknown>).every(isJsonValue);
  }
  return false;
}

export function assertJsonValue(value: unknown, label = 'value'): asserts value is JsonValue {
  if (!isJsonValue(value)) {
    throw new TypeError(`${label} must be a finite JSON-serializable value`);
  }
}

export function estimateJsonBytes(value: JsonValue): number {
  return Buffer.byteLength(JSON.stringify(value), 'utf8');
}
