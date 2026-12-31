import type Hyperswarm from "hyperswarm";
import pull from "pull-stream";
import Abortable from "pull-abortable";
import toPull from "stream-to-pull-stream";
import { makeDhtClientMultiserverAddress } from "./shared.js";
import Pushable from "pull-pushable";
import { ClientConnection } from "./swarm/client-connection.js";

export type DiscoveryKeyBase64 = String;

export default function makeDhtMultiserverPlugin(
  hyperswarm: Hyperswarm,
  opts: {
    scope: string;
    dhtProtocolPrefix: string;
  },
) {
  const topics: Array<Buffer> = [];
  const name = "dht-v2";

  const topicStream = Pushable<Uint8Array<ArrayBufferLike>>();

  function scope() {
    return opts.scope;
  }

  function parse(s: string): any {
    const parts = s.split(":");

    if (
      parts[0] &&
      parts[0] === opts.dhtProtocolPrefix &&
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
    const clientOpts = typeof x === "string" ? parse(x) : x;
    const topic = clientOpts.topic;
    const topicBuf = Buffer.from(topic);

    ClientConnection.connect(hyperswarm, topicBuf, {
      attempts: 5,
      intervalBetweenRetryMillis: 5_000,
      dhtProtocolPrefix: opts.dhtProtocolPrefix,
    })
      .then((connection) => cb(null, connection))
      .catch((err) => cb(err, null));
  }

  function server(
    onConnection: (duplexStream: any) => void,
    _errorCb: (err: any, result: any) => void,
  ) {
    hyperswarm.on("connection", (conn: any, peerInfo: any) => {
      if (peerInfo.client) {
        return;
      }

      onConnection(toDuplex(conn, "[server]", opts.dhtProtocolPrefix));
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
        .map((topic) =>
          makeDhtClientMultiserverAddress(opts.dhtProtocolPrefix, topic, ""),
        )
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

function toDuplex(conn: any, address: string, dhtProtocolPrefix: string) {
  const stream: any = toPull.duplex(conn);
  stream.address = `${dhtProtocolPrefix}:${address}`;
  return stream;
}

export type DhtMultiServerPlugin = ReturnType<typeof makeDhtMultiserverPlugin>;
