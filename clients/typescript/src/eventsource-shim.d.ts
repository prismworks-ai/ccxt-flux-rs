declare module "eventsource" {
  export default class EventSource {
    constructor(url: string);
    addEventListener(type: string, listener: (event: MessageEvent) => void): void;
    close(): void;
  }
}
