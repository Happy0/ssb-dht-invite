import type {
  Invite,
  InviteManager,
  IReadOnlyInviteDatabase,
} from "@happy0/blind-pairing-persisted";
import { type SsbPublicKey } from "./shared.js";
import crypto from 'crypto';

type InviteStatus = {
    note: string | null,
    expiresMillisSinceEpoch: number,
    inviteCode: string,
    used: boolean 
};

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

  async createInvite(expiresMillisSinceEpoch: number, note: string | null): Promise<string> {
    const meetAtTopic = crypto.randomBytes(32);

    const invite = await this.inviteManager.createInvite(meetAtTopic, {
      note: note,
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
      purpose: 'invitedDht',
    };

    await this.inviteManager.useInvite(invite, this.userPublicKey);

    return true;
  }

  async getInviteStatuses(): Promise<Array<InviteStatus>> {
    const result: Array<InviteStatus> = [];

    for await (const invite of this.database.getAllOutbound()) {

        const status: InviteStatus = {
            expiresMillisSinceEpoch: invite.expiresMillisSinceEpoch || (2147483647 * 1000),
            used: invite.remaining === 0,
            inviteCode: invite.invite.toBase64(),
            note: invite.note
        }

        result.push(status)
    }

    return result;
  }
}
