import type Hyperswarm from "hyperswarm";
import type { Duplex } from "pull-stream";
import { toDuplex } from "./stream-converter.js";
import type { SwarmTopic } from "hyperswarm";

export class ClientConnection {
  private hyperswarm: Hyperswarm;
  private topic: Buffer;
  private connected: boolean = false;
  opts: {
    attempts: number;
    intervalBetweenRetryMillis: number;
    dhtProtocolPrefix: string;
  };

  private constructor(
    hyperswarm: Hyperswarm,
    topic: Buffer,
    opts: {
      attempts: number;
      intervalBetweenRetryMillis: number;
      dhtProtocolPrefix: string;
    },
  ) {
    this.hyperswarm = hyperswarm;
    this.topic = topic;
    this.opts = opts;
  }

  static connect(
    hyperswarm: Hyperswarm,
    topic: Buffer,
    opts: {
      attempts: number;
      intervalBetweenRetryMillis: number;
      dhtProtocolPrefix: string;
    },
  ) {
    return new ClientConnection(hyperswarm, topic, opts).getConnection();
  }

  private async getConnection(): Promise<Duplex<any, any>> {
    const result: Promise<Duplex<any, any>> = new Promise((resolve, reject) => {
      let connectionHandler = (conn: any, peerInfo: any) => {
        if (!peerInfo.client) {
          return;
        }

        const isForTopic = peerInfo.topics.some((subscribedTopic: any) =>
          subscribedTopic.equals(this.topic),
        );

        if (isForTopic) {
          this.connected = true;
          this.hyperswarm.removeListener("connection", connectionHandler);

          // Leave the topic so that reconnections are handled by ssb's scheduler rather
          // the hyperswarm instance since the 'client' callback is meant to be 'fire once'
          this.hyperswarm.leave(this.topic);
          resolve(
            toDuplex(
              conn,
              this.topic.toString("base64"),
              this.opts.dhtProtocolPrefix,
            ),
          );
        }
      };

      this.hyperswarm.on("connection", connectionHandler);

      const swarmTopic = this.hyperswarm.join(this.topic, {
        server: false,
        client: true,
      });

      // Reject the promise if we don't connect successfully with our retry
      // policy
      this.connectOrTimeout(swarmTopic).catch((timeoutErr) => {
        if (!this.connected) {
          swarmTopic.destroy();
          this.hyperswarm.removeListener("connection", connectionHandler);
          reject(timeoutErr);
        }
      });
    });

    return result;
  }

  private async connectOrTimeout(swarmTopic: SwarmTopic): Promise<void> {
    return new Promise((resolve, reject) => {
      let retryCount = 0;

      // TODO: make/use an async version of setInterval - the combination of callbacks and promises here is dodgy
      // If the server isn't listening on the topic when the client tries to discover peers
      const retry = setInterval(() => {
        if (this.connected) {
          clearInterval(retry);
          resolve();
          return;
        } else if (retryCount === this.opts.attempts) {
          reject(new Error("connection timed out"));
          clearInterval(retry);
          return;
        }
        (swarmTopic as any).refresh().catch((e: any) => {
          console.warn(`Error while refreshing topic as client: ${e}`);
        });

        retryCount = retryCount + 1;
      }, this.opts.intervalBetweenRetryMillis);
    });
  }
}
