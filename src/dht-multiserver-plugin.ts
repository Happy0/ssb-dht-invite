import type Hyperswarm from "hyperswarm";
import type { Source } from "pull-stream";
import pull from "pull-stream";
import Abortable from 'pull-abortable';
import toPull from 'stream-to-pull-stream'
import { dhtProtocolPrefix, makeDhtClientMultiserverAddress } from "./shared.js";
import type { PushableStream } from "pull-pushable";

export type DiscoveryKeyBase64 = String;

export default function makeDhtMultiserverPlugin(
    hyperswarm: Hyperswarm,
    opts?: {
        scope: string,
    },
    ) {
    const topics: Array<Buffer> = [];
    const name = 'dht-v2';

    const topicStream: PushableStream<Uint8Array<ArrayBufferLike>> = Pushable<Uint8Array<ArrayBufferLike>>();

    function scope() {
        return opts?.scope || "public";
    }

    function parse(s: string): any {
        const parts = s.split(":");

        if (parts[0] && parts[0] === dhtProtocolPrefix && parts[1] && typeof parts[1] === 'string') {
            const topic = Uint8Array.fromBase64(parts[1]);
            
            return {
                protocol: name,
                topic: topic
            }
        } else {
            return;
        }
    }

    function client(x: any, cb: (err: any | undefined, result: any) => void): void {
        var clientOpts = typeof x === 'string' ? parse(x) : x;
        const topic = clientOpts.topic;

        const connectionHandler = (conn: any, peerInfo: any) => {
            if (!peerInfo.client) {
                return;
            }

            const isForTopic = peerInfo.topics.some((subscribedTopic: any) => subscribedTopic.equals(topic));

            if (isForTopic) {
                const stream = toPull(conn);
                cb(null, stream);

                hyperswarm.removeListener('on', connectionHandler);
            }
        }

        hyperswarm.on('connection', connectionHandler);
        hyperswarm.join(Buffer.from(topic), {server: false, client: true});
    };

    function server(
        onConnection: (duplexStream: any) => void,
        _errorCb: (err: any, result: any) => void,
        startedCb: (err: any, result: any) => void) {

        hyperswarm.on('connection', (conn: any, peerInfo: any) => {
            if (peerInfo.client) {
                return;
            }

            const stream = toPull(conn);
            onConnection(stream);
        });

        startedCb(null, true);

        const aborter = Abortable();

        pull(topicStream, aborter, pull.drain((discoveryKey: Uint8Array<ArrayBufferLike>) => {
            const topic = Buffer.from(discoveryKey);
            topics.push(topic);
            hyperswarm.join(topic, {server: true, client: false})
        }));

        return function () {
            aborter.abort();

            topics.forEach(topic => {
                hyperswarm.leave(topic);
            })
        }
    }

    function stringify(s: string) {
        if (s !== scope()) {
            return;
        } else {
            return topics.map(topic => makeDhtClientMultiserverAddress(topic)  ).join(";");
        }
    }

    function prepareToReceiveConnection(topic: Uint8Array<ArrayBufferLike>): void {
        topicStream.push(topic)
    }

    return {
        name: name,
        scope: scope,
        parse: parse,
        client: client,
        server: server,
        stringify: stringify,
        prepareToReceiveConnection
    }
}

export type DhtMultiServerPlugin = ReturnType<typeof makeDhtMultiserverPlugin>;

function Pushable<T>(): PushableStream<Uint8Array<ArrayBufferLike>, unknown> {
    throw new Error("Function not implemented.");
}
