const { DhtInvite } = require("../dist/index");
const util = require("node:util");
const ssbKeys = require("ssb-keys");
const Path = require("path");
const pull = require("pull-stream");

describe("End to end test", { timeout: 120000 }, () => {
  const plugin = DhtInvite({});

  const createSsbServer = require("ssb-server")
    .use(require("ssb-replicate"))
    .use(require("ssb-friends"))
    .use(require("ssb-conn"))
    .use(plugin);

  test("e2e test", { timeout: 120000 }, async () => {
    const alicePath = `/tmp/${crypto.randomUUID()}`;

    const keysAlice = ssbKeys.loadOrCreateSync(Path.join(alicePath, "secret"));

    const alice = createSsbServer({
      keys: keysAlice,
      local: false,
      path: alicePath,
      port: 8009,
      connections: {
        incoming: {
          dht: [{ transform: "shs", scope: "public" }],
        },
        outgoing: {
          dht: [{ transform: "shs", scope: "public" }],
        },
      },
    });

    const bobPath = `/tmp/${crypto.randomUUID()}`;

    const keysBob = ssbKeys.loadOrCreateSync(Path.join(bobPath, "secret"));

    const bob = createSsbServer({
      keys: keysBob,
      local: false,
      path: bobPath,
      port: 8010,
      connections: {
        incoming: {
          dht: [{ transform: "shs", scope: "public" }],
        },
        outgoing: {
          dht: [{ transform: "shs", scope: "public" }],
        },
      },
    });

    const invite = await util.promisify(alice.ssbDhtV2.createInvite)(
      "testaroonie",
      Date.now() + 3600000,
    );
    await util.promisify(bob.ssbDhtV2.useInvite)(invite);

    await publishPromise(bob, { type: "post", text: "testaroonie" });

    const result = await getFirstFeedMessage(alice, bob.id);

    expect(result.value.content.type).toStrictEqual("post");

    const connectionStatuses = await getConnectionStatuses(bob);

    expect(connectionStatuses.length).toStrictEqual(1);
    expect(connectionStatuses[0].id).toStrictEqual(alice.id);

    const inviteStatuses = await util.promisify(
      alice.ssbDhtV2.getInviteStatuses,
    )();

    expect(inviteStatuses.length).toStrictEqual(1);

    expect(inviteStatuses[0].note).toStrictEqual("testaroonie");
    expect(inviteStatuses[0].used).toStrictEqual(true);
  });
});

function publishPromise(ssbServer, msg) {
  return new Promise((resolve, reject) => {
    ssbServer.publish(msg, (err, result) => {
      if (err) {
        reject(err);
      } else {
        resolve(result);
      }
    });
  });
}

function getFirstFeedMessage(ssbServer, feedId) {
  const source = ssbServer.createHistoryStream({ id: feedId, live: true });
  return getFirstStreamItem(source);
}

function getConnectionStatuses(ssbServer) {
  const source = ssbServer.ssbDhtV2.getLiveDhtConnections();
  return getFirstStreamItem(source);
}

function getFirstStreamItem(source) {
  return new Promise((resolve, reject) => {
    pull(
      source,
      pull.filter((x) => !x.sync),
      pull.take(1),
      pull.collect((err, result) => {
        if (err) {
          reject(err);
        } else {
          resolve(result[0]);
        }
      }),
    );
  });
}
