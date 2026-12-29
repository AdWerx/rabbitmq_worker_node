import { describe, expect, test, jest } from "@jest/globals";
// import amqpMock from "../__mocks__/amqplib";
// jest.unstable_mockModule("amqplib", () => amqpMock);
// const amqp = await import("amqplib");
import { EventEmitter } from "node:events";
import amqp from "../__mocks__/amqplib";
import { Worker } from "../worker";
import { sleep } from "..";

describe("Stopping", () => {
  beforeEach(() => {
    jest.spyOn(global.console, "log");
    jest.spyOn(global.console, "error");
  });
  afterEach(() => jest.restoreAllMocks());

  test("gracefully stops allowing in-progress jobs to finish", async () => {
    const TestWorker = class extends Worker {};
    const conn = await amqp.connect();
    const chan = await conn.createChannel();
    const payload = { id: 123 };
    jest.spyOn(conn, "createChannel").mockImplementation(async () => chan);
    const done = jest.fn();
    const worker = new TestWorker()
      .from("events")
      .toConnect(() => conn)
      .on("error", console.error)
      .perform(async (data) => {
        await new Promise((resolve) => setTimeout(resolve, 500));
        done();
      });
    const ac = new AbortController();

    await worker.start(ac.signal);
    const message = await conn.push(
      "events",
      Buffer.from(JSON.stringify(payload))
    );
    expect(chan.ack).not.toHaveBeenCalled();
    ac.abort();
    expect(chan.cancel).toHaveBeenCalled();
    expect(chan.close).not.toHaveBeenCalled();

    await worker;

    expect(chan.close).toHaveBeenCalled();
    expect(conn.close).toHaveBeenCalled();
    expect(done).toHaveBeenCalled();
  });

  test("cancels the consumer before closing the channel when idle", async () => {
    const TestWorker = class extends Worker {};
    const conn = await amqp.connect();
    const worker = new TestWorker()
      .from("events")
      .toConnect(() => conn)
      .perform(() => {});
    const ac = new AbortController();

    await worker.start(ac.signal);
    const chan = conn.channels[1];
    const calls: string[] = [];
    chan.once("close", () => calls.push("close"));
    jest.spyOn(chan, "cancel").mockImplementation(async (consumerTag) => {
      await sleep(10);
      calls.push("cancel");
      return { consumerTag };
    });
    ac.abort();
    await worker;

    expect(calls).toEqual(["cancel", "close"]);
  });

  test("closes the connection when no other channels are open", async () => {
    const TestWorker = class extends Worker {};
    const { channels, ...conn } = await amqp.connect();
    const worker = new TestWorker()
      .from("events")
      // the object returned by amqplib has no `channels` property of its own
      .toConnect(() => Object.assign(new EventEmitter(), conn))
      .perform(() => {});
    const ac = new AbortController();

    await worker.start(ac.signal);
    ac.abort();
    await worker;

    expect(conn.close).toHaveBeenCalled();
  });

  test("leaves the connection open when another channel is using it", async () => {
    const TestWorker = class extends Worker {};
    const conn = await amqp.connect();
    const worker = new TestWorker()
      .from("events")
      .toConnect(() => conn)
      .perform(() => {});
    const ac = new AbortController();

    await worker.start(ac.signal);
    await conn.createChannel();
    ac.abort();
    await worker;

    expect(conn.close).not.toHaveBeenCalled();
  });

  test("still closes when the consumer cannot be cancelled", async () => {
    const TestWorker = class extends Worker {};
    const conn = await amqp.connect();
    const worker = new TestWorker()
      .from("events")
      .toConnect(() => conn)
      .perform(() => {});
    const ac = new AbortController();

    await worker.start(ac.signal);
    const chan = conn.channels[1];
    jest.spyOn(chan, "cancel").mockRejectedValue(new Error("Channel closed"));
    ac.abort();
    await worker;

    expect(chan.close).toHaveBeenCalled();
    expect(conn.close).toHaveBeenCalled();
  });

  test("closes a shared connection once when workers stop together", async () => {
    const TestWorker = class extends Worker {};
    const conn = await amqp.connect();
    const ac = new AbortController();
    const workers = ["a", "b", "c"].map((name) =>
      new TestWorker()
        .from(name)
        .toConnect(() => conn)
        .perform(() => {})
    );
    for (const worker of workers) await worker.start(ac.signal);

    ac.abort();
    await Promise.all(workers.map((worker) => worker.stopping));

    expect(conn.close).toHaveBeenCalledTimes(1);
  });

  test("stops when the connection is already closed", async () => {
    const TestWorker = class extends Worker {};
    const conn = await amqp.connect();
    const worker = new TestWorker()
      .from("events")
      .toConnect(() => conn)
      .perform(() => {});
    const ac = new AbortController();

    await worker.start(ac.signal);
    await conn.close();
    ac.abort();

    await expect(worker.stopping).resolves.toBe(true);
    expect(conn.close).toHaveBeenCalledTimes(1);
  });

  test("closes a connection that opens after the abort", async () => {
    const TestWorker = class extends Worker {};
    const conn = await amqp.connect();
    const onError = jest.fn();
    const worker = new TestWorker()
      .from("events")
      .toConnect(async () => {
        await sleep(20);
        return conn;
      })
      .perform(() => {})
      .on("error", onError);
    const ac = new AbortController();

    const starting = worker.start(ac.signal);
    ac.abort();
    await starting;
    await worker.stopping;

    expect(conn.close).toHaveBeenCalledTimes(1);
    expect(onError).not.toHaveBeenCalled();
  });

  test("closes a connection that reopens after the abort", async () => {
    const TestWorker = class extends Worker {};
    const first = await amqp.connect();
    const second = await amqp.connect();
    const connect = jest
      .fn<() => Promise<typeof first>>()
      .mockResolvedValueOnce(first)
      .mockImplementationOnce(async () => {
        await sleep(50);
        return second;
      });
    const worker = new TestWorker()
      .from("events")
      .toConnect(connect)
      .perform(() => {})
      .on("error", () => {});
    const ac = new AbortController();

    await worker.start(ac.signal);
    const chan = first.channels[1];
    first.emit("close", new Error("connection lost"));
    chan.emit("close");
    await sleep(20);
    expect(connect).toHaveBeenCalledTimes(2);
    ac.abort();
    await worker.stopping;

    expect(second.close).toHaveBeenCalledTimes(1);
  });
});
