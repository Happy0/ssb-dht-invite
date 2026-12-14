export const protocolVersion = 2;

export const dhtProtocolPrefix = `v${protocolVersion}_dht`;

export const makeDhtClientMultiserverAddress = (
  seed: Buffer<ArrayBufferLike>,
) => {
  return `${dhtProtocolPrefix}:${seed.toBase64()}`;
};

export type SsbPublicKey = string;
