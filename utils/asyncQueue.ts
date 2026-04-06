export class AsyncQueue<T> {
  private items: T[] = [];
  private waiting: ((item: T) => void)[] = [];

  push(item: T): void {
    if (this.waiting.length > 0) {
      const resolve = this.waiting.shift()!;
      resolve(item);
    } else {
      this.items.push(item);
    }
  }

  async pop(): Promise<T> {
    if (this.items.length > 0) {
      return this.items.shift()!;
    }
    return new Promise<T>((resolve) => {
      this.waiting.push(resolve);
    });
  }

  async popIf(predicate: (item: T) => boolean): Promise<T> {
    while (true) {
      const item = await this.pop();
      if (predicate(item)) {
        return item;
      }
    }
  }
}
