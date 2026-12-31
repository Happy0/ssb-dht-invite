import toPull from "stream-to-pull-stream";

export function toDuplex(
  conn: any,
  address: string,
  dhtProtocolPrefix: string,
) {
  const stream: any = toPull.duplex(conn);
  stream.address = `${dhtProtocolPrefix}:${address}`;
  return stream;
}
