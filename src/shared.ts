export const makeDhtClientMultiserverAddress = (
  dhtProtocolPrefix: string,
  seed: Buffer<ArrayBufferLike>,
  inviterSsbKey: string,
) => {
  const key = inviterSsbKey.slice(1, 45);

  return `${dhtProtocolPrefix}:${Buffer.from(seed).toString("base64")}~shs:${key}`;
};

export type SsbPublicKey = string;
