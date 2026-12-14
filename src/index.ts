import {
  BTreeInviteDatabase,
  InviteManager,
  SharedBlindPairing,
  type Invite,
  type IReadOnlyInviteDatabase,
} from "@happy0/blind-pairing-persisted";
import BlindPairing from "blind-pairing";
import Hyperswarm from "hyperswarm";
import c from "compact-encoding";
import Hyperbee from "hyperbee";
import Hypercore from "hypercore";
import path from "path";
import crypto from "bare-crypto";
import pull from "pull-stream";
import makeDhtMultiserverPlugin, {
  type DhtMultiServerPlugin,
} from "./dht-multiserver-plugin.js";
import { Friends } from "./sbot/friends.js";
import { Connections } from "./sbot/connections.js";
import { callbackify } from "util";
import { invitePurpose, type SsbPublicKey } from "./shared.js";
import { InviteCodeManager } from "./invite-code-manager.js";

const ssbPublicKeyCodec = c.utf8;

export default function create(opts: { ssbDir: string }) {
  return {
    name: "ssh-dht-v2",
    version: "1.0.0",
    init: function (stack: any) {
      const hyperswarm = new Hyperswarm();
      const multiServerPlugin: DhtMultiServerPlugin = initMultiserverPlugin(
        stack,
        hyperswarm,
      );

      const friends = new Friends(stack);
      const connections = new Connections(stack, multiServerPlugin);

      const userPublicKey = stack.id;
      const baseDir = createPluginDirIfNotExists(opts.ssbDir);

      const blindPairing = new BlindPairing(hyperswarm);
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
          return manager;
        });
      });

      const inviteCodeManager = Promise.all([inviteManager, db]).then(
        ([inviteManager, database]) =>
          new InviteCodeManager(inviteManager, database, userPublicKey),
      );

      return {
        createInvite: function (
          expiresMillisSinceEpoch: number,
          cb: (err: any, inviteCode?: string | undefined) => void,
        ) {
          callbackify(async () => {
            return (await inviteCodeManager).createInvite(
              expiresMillisSinceEpoch,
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
        getDhtConnections: function () {
          // TODO
          return pull.empty();
        },
      };
    },
    manifest: {
      createInvite: "async",
      useInvite: "async",
      getInviteStatuses: "async",
      getDhtConnections: "source",
    },
  };
}

async function createPluginDirIfNotExists(ssbDir: string): Promise<string> {
  throw new Error("wip");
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
    invitePurpose,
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
        console.log(err);
      });
  });

  eventEmitter.on("inviteConfirmed", (_invite, dhtTopic, inviterSsbKey) => {
    friends.followIfNotAlreadyFollows(inviterSsbKey).then((_) => {
      connections.addConnection(dhtTopic);
    });
  });

  return;
}

function initMultiserverPlugin(
  stack: any,
  hyperswarm: Hyperswarm,
): DhtMultiServerPlugin {
  const multiserverPlugin = makeDhtMultiserverPlugin(hyperswarm);
  stack.multiserver.transport(multiserverPlugin);
  return multiserverPlugin;
}

async function awaitIncomingConnections(
  database: IReadOnlyInviteDatabase<SsbPublicKey, SsbPublicKey>,
  connections: Connections,
): Promise<void> {
  for await (const outboundInvite of database.getAllOutbound()) {
    connections.prepareToReceiveConnection(outboundInvite.key);
  }
}
