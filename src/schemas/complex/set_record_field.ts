/**
 * Sets a field of a record that is being read.
 *
 * `__proto__` is a valid Avro name, but assigning to it calls a setter of
 * `Object.prototype` in most runtimes, which loses the value. It is defined as
 * a property instead. Other names are assigned, as that is faster.
 *
 * @param record The record to set the field of.
 * @param name The field's name.
 * @param value The field's value.
 */
export function setRecordField(
  record: Record<string, unknown>,
  name: string,
  value: unknown,
): void {
  if (name === "__proto__") {
    Object.defineProperty(record, name, {
      configurable: true,
      enumerable: true,
      value,
      writable: true,
    });
  } else {
    record[name] = value;
  }
}
