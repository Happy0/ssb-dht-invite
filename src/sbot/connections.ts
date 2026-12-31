import type { Source } from "pull-stream";
import type { DhtMultiServerPlugin } from "../dht-multiserver-plugin.js";
import { makeDhtClientMultiserverAddress } from "../shared.js";

import pull from "pull-stream";

export type ActiveDhtConnection = {
  id: string;
};

export class Connections {
  stack: any;
  dhtMultiserverPlugin: DhtMultiServerPlugin;
  dhtProtocolPrefix: string;

  constructor(
    stack: any,
    dhtMultiserverPlugin: DhtMultiServerPlugin,
    dhtProtocolPrefix: string,
  ) {
    this.stack = stack;
    this.dhtMultiserverPlugin = dhtMultiserverPlugin;
    this.dhtProtocolPrefix = dhtProtocolPrefix;
  }

  prepareToReceiveConnection(topic: Uint8Array): void {
    this.dhtMultiserverPlugin.prepareToReceiveConnection(topic);
  }

  addConnection(
    topic: Uint8Array<ArrayBufferLike>,
    inviterSsbKey: string,
  ): Promise<void> {
    return new Promise((resolve, reject) => {
      const extraData = {
        type: this.dhtProtocolPrefix,
      };

      const address = makeDhtClientMultiserverAddress(
        this.dhtProtocolPrefix,
        Buffer.from(topic),
        inviterSsbKey,
      );

      this.stack.conn.remember(address, extraData, (err: any) => {
        console.error(err);
      });

      this.stack.conn.connect(address, extraData, (err: any, result: any) => {
        if (err) {
          console.error(err);
          reject(err);
        } else {
          resolve(result);
        }
      });
    });
  }

  getLiveDhtConnections(): Source<Array<ActiveDhtConnection>> {
    return pull(
      this.stack.conn.peers(),
      pull.map((entries: Array<[any, any]>) => {
        return entries
          .filter(
            ([address, data]) =>
              this.isDhtAddress(address) && data.state === "connected",
          )
          .map(([_address, _data]) => ({ id: _data.key }));
      }),
    );
  }

  isDhtAddress(address: any): unknown {
    return address.startsWith(this.dhtProtocolPrefix);
  }
}
