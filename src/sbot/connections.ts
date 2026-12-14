import type { DhtMultiServerPlugin } from "../dht-multiserver-plugin.js";
import { dhtProtocolPrefix, makeDhtClientMultiserverAddress } from "../shared.js";


export class Connections {
    stack: any;
    dhtMultiserverPlugin: DhtMultiServerPlugin;

    constructor (dhtMultiserverPlugin: DhtMultiServerPlugin, stack: any) {
        this.stack = stack;
        this.dhtMultiserverPlugin = dhtMultiserverPlugin;
    }

    prepareToReceiveConnection(topic: Uint8Array): void {
        this.dhtMultiserverPlugin.prepareToReceiveConnection(topic);
    }

    addConnection(topic: Uint8Array<ArrayBufferLike>): Promise<void> {
        return new Promise((resolve, reject) => {
            const extraData = {
                type: dhtProtocolPrefix
            }

            const address = makeDhtClientMultiserverAddress(Buffer.from(topic));
            this.stack.conn.remember(address, extraData)

            this.stack.conn.connect(address, extraData, (err: any, result: any) => {
                if (err) {
                    reject(err);
                } else {
                    resolve(result);
                }
            })

        })
    }

}