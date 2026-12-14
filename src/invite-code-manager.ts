import type {
  Invite,
  InviteManager,
  IReadOnlyInviteDatabase,
} from "@happy0/blind-pairing-persisted";
import { invitePurpose, type SsbPublicKey } from "./shared.js";
import crypto from "bare-crypto";

type InviteStatus = {};

export class InviteCodeManager {
  private inviteManager: InviteManager<string, string>;
  database: IReadOnlyInviteDatabase<string, string>;
  userPublicKey: string;

  constructor(
    inviteManager: InviteManager<SsbPublicKey, SsbPublicKey>,
    database: IReadOnlyInviteDatabase<SsbPublicKey, SsbPublicKey>,
    userPublicKey: SsbPublicKey,
  ) {
    this.inviteManager = inviteManager;
    this.database = database;
    this.userPublicKey = userPublicKey;
  }

  async createInvite(expiresMillisSinceEpoch: number): Promise<string> {
    const dhtReplicationKey = crypto
      .generateKeyPair("ed25519")
      .publicKey.export();

    const invite = await this.inviteManager.createInvite(dhtReplicationKey, {
      count: 1,
      expiresMillisSinceEpoch: expiresMillisSinceEpoch,
      additionalData: this.userPublicKey,
    });
    return invite.invite.toBase64();
  }

  async useInvite(inviteCode: string): Promise<boolean> {
    const decodedInvite = Uint8Array.fromBase64(inviteCode);

    const invite: Invite = {
      invite: decodedInvite,
      purpose: invitePurpose,
    };

    await this.inviteManager.useInvite(invite, this.userPublicKey);

    return true;
  }

  async getInviteStatuses(): Promise<Array<InviteStatus>> {
    throw new Error("wip");
  }
}
