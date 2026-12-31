import util from "util";

export class Friends {
  stack: any;

  constructor(stack: any) {
    this.stack = stack;
  }

  async followIfNotAlreadyFollows(publicKey: string): Promise<void> {
    const isFollowing = util.promisify(this.stack.friends.isFollowing);
    const follow = util.promisify(this.stack.friends.follow);

    const alreadyFollows = await isFollowing({
      source: this.stack.id,
      dest: publicKey,
    });

    if (!alreadyFollows) {
      await follow(publicKey, null);
    }
  }
}
