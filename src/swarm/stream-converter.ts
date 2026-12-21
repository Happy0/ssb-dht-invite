import toPull from "stream-to-pull-stream";
import { dhtProtocolPrefix } from "../shared.js";

export function toDuplex(conn: any, address :string) {
  const stream: any = toPull.duplex(conn);
  stream.address = `${dhtProtocolPrefix}:${address}`;
  return stream;
}