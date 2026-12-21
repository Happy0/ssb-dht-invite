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

export type DiscoveryKeyBase64 = String;

export default function makeDhtMultiserverPlugin(
  hyperswarm: Hyperswarm,
  opts?: {
    scope: string;
  },
) {
  const topics: Array<Buffer> = [];
  const name = "dht-v2";

  const topicStream =
    Pushable<Uint8Array<ArrayBufferLike>>();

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
      const buf = Buffer.from(parts[1], 'base64');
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

    const connectionHandler = (conn: any, peerInfo: any) => {
      console.log("conn 1")
      if (!peerInfo.client) {
        return;
      }

      console.log("conn 2")
      const isForTopic = peerInfo.topics.some((subscribedTopic: any) =>
        subscribedTopic.equals(topic),
      );

      if (isForTopic) {
        const stream = toPull(conn);
        cb(null, stream);

        hyperswarm.removeListener("on", connectionHandler);
      }
    };

    hyperswarm.on("connection", connectionHandler);
    const topicBuf = Buffer.from(topic);
    const y = hyperswarm.join(topicBuf, { server: false, client: true });

    y.flushed()

    console.log("Joined! " + topicBuf.toString('base64'))

  }

  function server(
    onConnection: (duplexStream: any) => void,
    _errorCb: (err: any, result: any) => void,
  ) {
    hyperswarm.on("connection", (conn: any, peerInfo: any) => {
      if (peerInfo.client) {
        return;
      }

      const stream = toPull(conn);
      onConnection(stream);
      console.log("server on connection success")
    });

    const aborter = Abortable();

    pull(
      topicStream,
      aborter,
      pull.drain((discoveryKey: Uint8Array<ArrayBufferLike>) => {
        const topic = Buffer.from(discoveryKey);
        topics.push(topic);
        const x = hyperswarm.join(topic, { server: true, client: false });

        x.flushed()

            console.log("Server joined! " + topic.toString('base64'))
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

export type DhtMultiServerPlugin = ReturnType<typeof makeDhtMultiserverPlugin>;