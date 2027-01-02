import {
  BTreeInviteDatabase,
  InviteManager,
  SharedBlindPairing,
  type IReadOnlyInviteDatabase,
} from "@happy0/blind-pairing-persisted";
import BlindPairing from "blind-pairing";
import Hyperswarm from "hyperswarm";
import c from "compact-encoding";
import Hyperbee from "hyperbee";
import Hypercore from "hypercore";
import path from "path";
import makeDhtMultiserverPlugin, {
  type DhtMultiServerPlugin,
} from "./dht-multiserver-plugin.js";
import { Friends } from "./sbot/friends.js";
import { Connections } from "./sbot/connections.js";
import { callbackify } from "util";
import { type SsbPublicKey } from "./shared.js";
import { InviteCodeManager } from "./invite-code-manager.js";
import fs from "fs";

const ssbPublicKeyCodec = c.utf8;

export function DhtInvite(opts: {
  connectionHyperswarm: Hyperswarm | undefined;
  inviteHyperswarm: Hyperswarm | undefined;
  dhtProtocolPrefix: string | undefined;
}) {
  return {
    name: "ssb-dht-v2",
    version: "1.0.0",
    init: function (stack: any) {
      const dhtProtocolPrefix = opts.dhtProtocolPrefix || "dht";

      const connectionHyperswarm =
        opts.connectionHyperswarm || new Hyperswarm();
      const multiServerPlugin: DhtMultiServerPlugin = initMultiserverPlugin(
        stack,
        connectionHyperswarm,
        dhtProtocolPrefix,
      );

      const friends = new Friends(stack);
      const connections = new Connections(
        stack,
        multiServerPlugin,
        dhtProtocolPrefix,
      );

      const userPublicKey = stack.id;
      const baseDir = createPluginDirIfNotExists(stack.config.path);

      const pairingHyperswarm = opts.inviteHyperswarm || new Hyperswarm();
      const blindPairing = new BlindPairing(pairingHyperswarm);
      const sharedBlindPairing = new SharedBlindPairing(blindPairing);

      const db = baseDir.then((dir) => createDatabase(dir));

      const inviteManager = db.then((database) => {
        return awaitIncomingConnections(database, connections).then((_) => {
          const manager = new InviteManager<SsbPublicKey, SsbPublicKey>(
            sharedBlindPairing,
            "ssb-dht",
            database,
            ssbPublicKeyCodec,
            ssbPublicKeyCodec,
          );

          handleInviteEvents(connections, friends, manager);
          return manager.ready().then(() => manager);
        });
      });

      const inviteCodeManager = Promise.all([inviteManager, db]).then(
        ([inviteManager, database]) =>
          new InviteCodeManager(inviteManager, database, userPublicKey),
      );

      return {
        createInvite: function (
          note: string | null,
          expiresMillisSinceEpoch: number,
          cb: (err: any, inviteCode?: string | undefined) => void,
        ) {
          callbackify(async () => {
            return (await inviteCodeManager).createInvite(
              expiresMillisSinceEpoch,
              note,
            );
          })(cb);
        },
        useInvite: function (
          inviteCode: string,
          cb: (err: any, result?: boolean) => void,
        ) {
          callbackify(async () => {
            return (await inviteCodeManager).useInvite(inviteCode);
          })(cb);
        },
        getInviteStatuses: function (
          cb: (error: any, result?: Array<any>) => void,
        ) {
          callbackify(async () => {
            return (await inviteCodeManager).getInviteStatuses();
          })(cb);
        },
        getLiveDhtConnections: function () {
          return connections.getLiveDhtConnections();
        },
      };
    },
    manifest: {
      createInvite: "async",
      useInvite: "async",
      getInviteStatuses: "async",
      getLiveDhtConnections: "source",
    },
  };
}

async function createPluginDirIfNotExists(ssbDir: string): Promise<string> {
  const targetPath = path.join(ssbDir, "dhtPlugin");
  return fs.promises
    .mkdir(targetPath)
    .then((_) => ssbDir)
    .catch((e) => {
      if (e.code === "EEXIST") {
        return targetPath;
      } else {
        console.error(e);
        throw e;
      }
    });
}

async function createDatabase(
  baseDir: string,
): Promise<BTreeInviteDatabase<SsbPublicKey, SsbPublicKey>> {
  const corePath = path.join(baseDir, "inviteDb");
  const core = new Hypercore(corePath);
  await core.ready();

  const hyperbee = new Hyperbee(core);
  await hyperbee.ready();

  return new BTreeInviteDatabase<SsbPublicKey, SsbPublicKey>(
    hyperbee,
    "invitedDht",
    ssbPublicKeyCodec,
    ssbPublicKeyCodec,
  );
}

function handleInviteEvents(
  connections: Connections,
  friends: Friends,
  inviteManager: InviteManager<SsbPublicKey, SsbPublicKey>,
): void {
  const eventEmitter = inviteManager.events;

  eventEmitter.on("inviteAccepted", (invite, inviteeSsbKey) => {
    const dhtTopic = invite.key;
    friends
      .followIfNotAlreadyFollows(inviteeSsbKey)
      .then((_) => connections.prepareToReceiveConnection(dhtTopic))
      .catch((err) => {
        console.error(err);
      });
  });

  eventEmitter.on("inviteConfirmed", (_invite, dhtTopic, inviterSsbKey) => {
    friends
      .followIfNotAlreadyFollows(inviterSsbKey)
      .then((_) => {
        connections.addConnection(dhtTopic, inviterSsbKey);
      })
      .catch((err) => console.error(err));
  });

  return;
}

function initMultiserverPlugin(
  stack: any,
  hyperswarm: Hyperswarm,
  dhtProtocolPrefix: string,
): DhtMultiServerPlugin {
  const multiserverPlugin = makeDhtMultiserverPlugin(hyperswarm, {
    scope: "public",
    dhtProtocolPrefix: dhtProtocolPrefix,
  });
  stack.multiserver.transport({
    name: "dht",
    create: () => multiserverPlugin,
  });
  return multiserverPlugin;
}

async function awaitIncomingConnections(
  database: IReadOnlyInviteDatabase<SsbPublicKey, SsbPublicKey>,
  connections: Connections,
): Promise<void> {
  for await (const outboundInvite of database.getAllOutbound()) {
    // Only listen for connections on invites that have been redeemed
    if (outboundInvite.remaining === 0) {
      connections.prepareToReceiveConnection(outboundInvite.key);
    }
  }
}
