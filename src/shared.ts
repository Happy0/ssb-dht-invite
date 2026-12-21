export const protocolVersion = 2;

export const dhtProtocolPrefix = `dht`;

export const makeDhtClientMultiserverAddress = (
  seed: Buffer<ArrayBufferLike>,
  inviterSsbKey: string,
) => {
  const key = inviterSsbKey.slice(1, 45);

  return `${dhtProtocolPrefix}:${Buffer.from(seed).toString("base64")}~shs:${key}`;
};

export type SsbPublicKey = string;
