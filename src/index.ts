import { BTreeInviteDatabase, InviteManager, SharedBlindPairing, type InternalOutboundInvite, type Invite, type OutboundAdditionalData } from '@happy0/blind-pairing-persisted'
import BlindPairing from 'blind-pairing';
import Hyperswarm from 'hyperswarm';
import c from 'compact-encoding';
import Hyperbee from 'hyperbee';
import Hypercore from 'hypercore';
import path from 'path';
import crypto from 'bare-crypto';
import pull from 'pull-stream';
import Pushable, { type PushableStream } from 'pull-pushable';
import makeDhtMultiserverPlugin from './dht-multiserver-plugin.js';

export type SsbPublicKey = String;
const ssbPublicKeyCodec = c.utf8;
const purpose = 'ssbDhtInvite';

export default function create(opts: {
    ssbDir: string
}) {
    
    return {
        name: "ssh-dht-v2",
        version: "1.0.0",
        init: function(stack: any) {
            const acceptedInviteDiscoveryKeyStream: PushableStream<Uint8Array<ArrayBufferLike>> = Pushable<Uint8Array<ArrayBufferLike>>();
            const hyperswarm = new Hyperswarm();

            initMultiserverPlugin(stack, hyperswarm, acceptedInviteDiscoveryKeyStream);

            const userPublicKey = stack.id;
            const baseDir = createPluginDirIfNotExists(opts.ssbDir);

            const blindPairing = new BlindPairing(hyperswarm);
            const sharedBlindPairing = new SharedBlindPairing(blindPairing);

            const inviteManager = baseDir
                .then(dir => createDatabase(dir))
                .then(database => new InviteManager<SsbPublicKey, SsbPublicKey>(
                    sharedBlindPairing,
                    "ssb-dht",
                    database,
                    ssbPublicKeyCodec,
                    ssbPublicKeyCodec)
                )
                .then(manager => manager.ready().then(_ => {
                    handleInviteEvents(stack, acceptedInviteDiscoveryKeyStream, manager)
                    return manager
                }));

            return {
                createInvite: function (expiresMillisSinceEpoch: number, cb: (err: any, inviteCode?: string | undefined) => void) {
                    inviteManager
                        .then(manager => {
                            const dhtReplicationKey = crypto.generateKeyPair('ed25519').publicKey.export();
                            return manager.createInvite(dhtReplicationKey, {count: 1, expiresMillisSinceEpoch: expiresMillisSinceEpoch, additionalData: userPublicKey})
                        })
                        .then(invite => {
                            return invite.invite.toBase64();
                        })
                        .then(result => cb(null, result))
                        .catch(err => cb(err))
                },
                useInvite: function(inviteCode: string, cb: (err: any, result: boolean) => void) {
                    const decodedInvite = Uint8Array.fromBase64(inviteCode);

                    const invite: Invite = {
                        invite: decodedInvite,
                        purpose: purpose
                    }

                    return inviteManager.then(manager => manager.useInvite(invite, userPublicKey))     
                        .then(_ => cb(null, false))
                        .catch(err => cb(err, true))
                },
                getInviteStatuses: function(cb: (error: any, result: Array<any>) => void) {
                    // TODO
                    cb(null, []);
                },
                getDhtConnections: function() {
                    // TODO
                    return pull.empty();
                }
            }
        },
        manifest: {
            "createInvite": "async",
            "useInvite": "async",
            "getInviteStatuses": "async",
            "getDhtConnections": "source"
        }
    }
}

async function createPluginDirIfNotExists(ssbDir: string): Promise<string> {
    throw new Error("wip")
}

async function createDatabase(baseDir: string): Promise<BTreeInviteDatabase<SsbPublicKey, SsbPublicKey>> {
    const corePath = path.join(baseDir, "inviteDb");
    const core = new Hypercore(corePath);
    await core.ready();

    const hyperbee = new Hyperbee(core);
    await hyperbee.ready();

    return new BTreeInviteDatabase<SsbPublicKey, SsbPublicKey>(
        hyperbee,
        purpose,
        ssbPublicKeyCodec,
        ssbPublicKeyCodec
    );
}

function handleInviteEvents(
    stack: any,
    p: PushableStream<Uint8Array<ArrayBufferLike>>,
    inviteManager: InviteManager<SsbPublicKey, SsbPublicKey>): void {
    const eventEmitter = inviteManager.events;

    eventEmitter.on('inviteAccepted', (invite, inviteeSsbKey) => {
        const dhtKey = invite.key;


    });

    eventEmitter.on('inviteConfirmed', (invite, dhtKey, inviterSsbKey) => {

    });

    return;
}

function getPublicKey(stack: any): Promise<string> {
    return Promise.resolve(stack.id);
}

function initMultiserverPlugin(stack: any, hyperswarm: Hyperswarm, acceptedInviteDiscoveryKeyStream: PushableStream<Uint8Array<ArrayBufferLike>, unknown>) {
    const multiserverPlugin = makeDhtMultiserverPlugin(hyperswarm, acceptedInviteDiscoveryKeyStream);
    stack.multiserver.transport(multiserverPlugin);
}
