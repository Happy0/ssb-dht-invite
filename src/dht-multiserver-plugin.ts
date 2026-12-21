import type Hyperswarm from "hyperswarm";
import type { Source } from "pull-stream";
import pull from "pull-stream";
import Abortable from "pull-abortable";
import toPull from "stream-to-pull-stream";
import {
  dhtProtocolPrefix,
  makeDhtClientMultiserverAddress,
} from "./shared.js";
import Pushable from "pull-pushable";
import { clearInterval } from "timers";

export type DiscoveryKeyBase64 = String;

export default function makeDhtMultiserverPlugin(
  hyperswarm: Hyperswarm,
  opts?: {
    scope: string;
  },
) {
  const topics: Array<Buffer> = [];
  const name = "dht-v2";

  const topicStream = Pushable<Uint8Array<ArrayBufferLike>>();

  function scope() {
    return opts?.scope || "public";
  }

  function parse(s: string): any {
    const parts = s.split(":");

    if (
      parts[0] &&
      parts[0] === dhtProtocolPrefix &&
      parts[1] &&
      typeof parts[1] === "string"
    ) {
      const buf = Buffer.from(parts[1], "base64");
      const topic = Uint8Array.from(buf);

      return {
        protocol: name,
        topic: topic,
      };
    } else {
      return;
    }
  }

  function client(
    x: any,
    cb: (err: any | undefined, result: any) => void,
  ): void {
    var clientOpts = typeof x === "string" ? parse(x) : x;
    const topic = clientOpts.topic;
    const topicBuf = Buffer.from(topic);

    const connectionHandler = (conn: any, peerInfo: any) => {
      if (!peerInfo.client) {
        return;
      }

      const isForTopic = peerInfo.topics.some((subscribedTopic: any) =>
        subscribedTopic.equals(topic),
      );

      if (isForTopic) {
        clearInterval(retry);
        hyperswarm.removeListener("connection", connectionHandler);

        cb(null, toDuplex(conn, Buffer.from(topic).toString("base64")));

        // Leave the topic so that reconnections are handled by ssb's scheduler rather
        // the hyperswarm instance since the 'client' callback is meant to be 'fire once'
        hyperswarm.leave(topicBuf);
      }
    };

    hyperswarm.on("connection", connectionHandler);

    const swarmTopic = hyperswarm.join(topicBuf, {
      server: false,
      client: true,
    });

    let retryCount = 0;
    const retry = setInterval(() => {
      (swarmTopic as any).refresh().catch(() => {});
      retryCount = retryCount + 1;
      if (retryCount === 5) {
        clearInterval(retry);
      }
    }, 5_000);
  }

  function server(
    onConnection: (duplexStream: any) => void,
    _errorCb: (err: any, result: any) => void,
  ) {
    hyperswarm.on("connection", (conn: any, peerInfo: any) => {
      if (peerInfo.client) {
        return;
      }

      onConnection(toDuplex(conn, "[server]"));
    });

    const aborter = Abortable();

    pull(
      topicStream,
      aborter,
      pull.drain((discoveryKey: Uint8Array<ArrayBufferLike>) => {
        const topic = Buffer.from(discoveryKey);
        topics.push(topic);

        hyperswarm.join(topic, { server: true, client: false });
      }),
    );

    return function () {
      aborter.abort();

      topics.forEach((topic) => {
        hyperswarm.leave(topic);
      });
    };
  }

  function stringify(s: string) {
    if (s !== scope()) {
      return;
    } else {
      return topics
        .map((topic) => makeDhtClientMultiserverAddress(topic, ""))
        .join(";");
    }
  }

  function prepareToReceiveConnection(
    topic: Uint8Array<ArrayBufferLike>,
  ): void {
    topicStream.push(topic);
  }

  return {
    name: name,
    scope: scope,
    parse: parse,
    client: client,
    server: server,
    stringify: stringify,
    prepareToReceiveConnection,
  };
}

function toDuplex(conn: any, address :string) {
  const stream: any = toPull.duplex(conn);
  stream.address = `${dhtProtocolPrefix}:${address}`;
  return stream;
}

export type DhtMultiServerPlugin =ReturnType<typeof makeDhtMultiserverPlugin>;
