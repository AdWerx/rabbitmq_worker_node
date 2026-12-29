import type { Channel } from "amqplib";
import type { Socket } from "net";

export { Worker, Worker as default } from "./worker.js";
export type {
  Context,
  ParserAlias,
  ParserFunction,
  PartialWorkerOptions,
  PerformFunction,
  WorkerOptions,
} from "./worker.js";
export { Exchange } from "./exchange.js";
export type { ExchangeOptions } from "./exchange.js";
export { Queue } from "./queue.js";
export type { PartialQueueOptions, QueueOptions } from "./queue.js";
export type { ConnectionFactoryFunction } from "./session.js";

export interface StringIndexed {
  [key: string]: any;
}

export const sleep = (ms: number) =>
  new Promise((resolve) => setTimeout(resolve, ms));

// Declared structurally: the name of amqplib's connection type differs between
// @types/amqplib releases.
export interface AmqpConnection {
  close: () => Promise<void>;
  emit: (eventName: string | symbol, ...args: any[]) => boolean;
  createChannel: () => Promise<AmqpChannel>;
  once: (
    eventName: string | symbol,
    listener: (...args: any[]) => void
  ) => AmqpConnection;
  on: (
    eventName: string | symbol,
    listener: (...args: any[]) => void
  ) => AmqpConnection;
  connection: {
    serverProperties: StringIndexed;
    stream?: Socket;
    channels?: unknown[];
  };
}

export interface AmqpChannel
  extends Pick<
    Channel,
    | "assertExchange"
    | "assertQueue"
    | "bindQueue"
    | "close"
    | "prefetch"
    | "consume"
    | "ack"
    | "sendToQueue"
    | "cancel"
    | "emit"
  > {
  connection?: unknown;
  once: (
    eventName: string | symbol,
    listener: (...args: any[]) => void
  ) => AmqpChannel;
}
