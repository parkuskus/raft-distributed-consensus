export class KVStore {
  private readonly values = new Map<string, string>();

  ping() {
    return "PONG";
  }

  get(key: string) {
    return this.values.get(key) ?? "";
  }

  set(key: string, value: string) {
    this.values.set(key, value);
    return "OK";
  }

  strln(key: string) {
    return Array.from(this.get(key)).length;
  }

  del(key: string) {
    const value = this.get(key);
    this.values.delete(key);
    return value;
  }

  append(key: string, value: string) {
    this.values.set(key, this.get(key) + value);
    return "OK";
  }
}
