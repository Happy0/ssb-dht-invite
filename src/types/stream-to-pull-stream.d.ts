declare module "stream-to-pull-stream" {
  
  import type { Duplex, Sink, Source } from "pull-stream";

  namespace toPull {
    function duplex<In = any, Out = any>(
      stream: any,
      cb?: (err?: any) => void,
    ): Duplex<In, Out>;
    function source<T = any>(stream: any): Source<T>;
    function sink<T = any>(stream: any, cb?: (err?: any) => void): Sink<T>;
  }

  export default toPull;
}
