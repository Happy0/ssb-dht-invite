import type { Source } from "pull-stream";
import type { DhtMultiServerPlugin } from "../dht-multiserver-plugin.js";
import {
  dhtProtocolPrefix,
  makeDhtClientMultiserverAddress,
} from "../shared.js";

import pull from 'pull-stream';

export type ActiveDhtConnection = {
  ident: string
}

export class Connections {
  stack: any;
  dhtMultiserverPlugin: DhtMultiServerPlugin;

  constructor(stack: any, dhtMultiserverPlugin: DhtMultiServerPlugin) {
    this.stack = stack;
    this.dhtMultiserverPlugin = dhtMultiserverPlugin;
  }

  prepareToReceiveConnection(topic: Uint8Array): void {
    console.log(this.dhtMultiserverPlugin);
    this.dhtMultiserverPlugin.prepareToReceiveConnection(topic);
  }

  addConnection(topic: Uint8Array<ArrayBufferLike>, inviterSsbKey: string): Promise<void> {
    return new Promise((resolve, reject) => {
      const extraData = {
        type: dhtProtocolPrefix,
      };

      console.log("Adding connection!")

      const address = makeDhtClientMultiserverAddress(Buffer.from(topic), inviterSsbKey);
      console.log(address);

      this.stack.conn.remember(address, extraData, (err: any) => {
        console.error(err)
      });

      this.stack.conn.connect(address, extraData, (err: any, result: any) => {
        if (err) {
          console.log(err)
          reject(err);
        } else {
          console.log(result)
          resolve(result);
        }
      });
    });
  }

  getLiveDhtConnections(): Source<Array<ActiveDhtConnection>> {
    return pull(
      this.stack.conn().liveEntries(),
      pull.map((entries: Array<[any, any]>) => {
        return entries.filter(([address, data]) => isDhtAddress(address)).map(([_address, _data]) => ({ident: _data.key}))
      })
    )
  }

}

function isDhtAddress(address: any): unknown {
  return address.startsWith(dhtProtocolPrefix)
}

