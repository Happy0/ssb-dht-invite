const DhtInvite = require("../dist/index").default;
const util = require("node:util");
const ssbKeys = require("ssb-keys");
const Path = require("path");
const pull = require('pull-stream')

describe("End to end test", { timeout: 120000 }, () => {
  const plugin = DhtInvite({});

  const createSsbServer = require("ssb-server")
    .use(require("ssb-db"))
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

    const result = await getFirstFeedMessage(alice, bob.id)

    expect(result.value.content.type).toStrictEqual('post');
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
  return new Promise((resolve, reject) => {
    const source = ssbServer.createHistoryStream({ id: feedId, live: true });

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
